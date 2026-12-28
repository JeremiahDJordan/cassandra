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

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import com.google.common.primitives.Floats;
import org.junit.Test;

import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;

import static java.nio.ByteBuffer.allocate;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_MAX_ANALYZED_SIZE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_MAX_STRING_TERM_SIZE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_MAX_VECTOR_TERM_SIZE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VALIDATE_MAX_TERM_SIZE_AT_COORDINATOR;
import static org.apache.cassandra.config.DataStorageSpec.DataStorageUnit.BYTES;
import static org.apache.cassandra.index.sai.NotIndexedValues.NGRAM_ANALYZER;
import static org.apache.cassandra.index.sai.NotIndexedValues.NGRAM_VALUE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

/**
 * How the legacy SAI term size system properties interact with the {@link Guardrails#saiStringTermSize} guardrail,
 * which applies by default (see {@link IndexContext#maxTermSize()}):
 * <ul>
 *   <li>{@code cassandra.sai.validate_max_term_size_at_coordinator=false} disables the coordinator check, so oversized
 *   terms are written but not indexed;</li>
 *   <li>{@code cassandra.sai.validate_max_term_size_at_coordinator=true} rejects terms over the maximum term size with
 *   an {@link InvalidRequestException}, whoever writes them;</li>
 *   <li>{@code cassandra.sai.max_string_term_size_kb}, if set, is the maximum size of an indexed term, and client
 *   writes of larger terms are rejected;</li>
 *   <li>without a guardrail failure threshold, the maximum size of an indexed term is the default of that property,
 *   except for vectors, which have none.</li>
 * </ul>
 */
public class GuardrailSaiTermSizeLegacyPropertiesTest extends ValueThresholdTester
{
    private static final int WARN_THRESHOLD = 1024; // bytes
    private static final int FAIL_THRESHOLD = WARN_THRESHOLD * 4; // bytes

    public GuardrailSaiTermSizeLegacyPropertiesTest()
    {
        super(WARN_THRESHOLD + "B",
              FAIL_THRESHOLD + "B",
              Guardrails.saiStringTermSize,
              Guardrails::setSaiStringTermSizeThreshold,
              Guardrails::getSaiStringTermSizeWarnThreshold,
              Guardrails::getSaiStringTermSizeFailThreshold,
              bytes -> new DataStorageSpec.LongBytesBound(bytes, BYTES).toString(),
              size -> new DataStorageSpec.LongBytesBound(size).toBytes());
    }

    @Override
    protected int warnThreshold()
    {
        return WARN_THRESHOLD;
    }

    @Override
    protected int failThreshold()
    {
        return FAIL_THRESHOLD;
    }

    @Test
    public void testCoordinatorValidationDisabled() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(SAI_VALIDATE_MAX_TERM_SIZE_AT_COORDINATOR, false))
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
            String index = createIndex("CREATE INDEX ON %s (v) USING 'sai'");

            // no failure, but the oversized term is not indexed (the max term size is the failure threshold)
            ByteBuffer large = allocate(WARN_THRESHOLD + 1);
            ByteBuffer oversized = allocate(FAIL_THRESHOLD + 1);
            assertValid("INSERT INTO %s (k, v) VALUES (0, ?)", large);
            assertWarnsNotIndexed(IndexContext.TERM_NOT_INDEXED_WARNING, index, () -> execute("INSERT INTO %s (k, v) VALUES (1, ?)", oversized));
            assertIndexedRows(large, 1);
            assertIndexedRows(oversized, 0);
        }
    }

    @Test
    public void testLegacyCoordinatorValidation() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(SAI_VALIDATE_MAX_TERM_SIZE_AT_COORDINATOR, true))
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
            createIndex("CREATE INDEX ON %s (v) USING 'sai'");

            // the guardrail isn't applied, terms over the max term size are rejected for any user
            assertValid("INSERT INTO %s (k, v) VALUES (0, ?)", allocate(WARN_THRESHOLD + 1));
            assertValid("INSERT INTO %s (k, v) VALUES (1, ?)", allocate(FAIL_THRESHOLD));
            for (ClientState state : new ClientState[]{ userClientState, superClientState, systemClientState })
            {
                ClientWarn.instance.captureWarnings();
                try
                {
                    assertThatThrownBy(() -> execute(state, "INSERT INTO %s (k, v) VALUES (2, ?)",
                                                     Collections.singletonList(allocate(FAIL_THRESHOLD + 1))))
                    .isInstanceOf(InvalidRequestException.class)
                    .isNotInstanceOf(GuardrailViolatedException.class)
                    .hasMessageContaining("Term of column v exceeds the byte limit for index");
                    assertThat(ClientWarn.instance.getWarnings()).isNull();
                }
                finally
                {
                    ClientWarn.instance.resetWarnings();
                }
            }
        }
    }

    @Test
    public void testExcludedUsersWriteOversizedTermsWithoutIndexingThem() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        String index = createIndex("CREATE INDEX ON %s (v) USING 'sai'");

        // the guardrail doesn't apply to superusers and internal writes, but oversized terms are still not indexed
        ByteBuffer oversized1 = allocate(FAIL_THRESHOLD + 1);
        ByteBuffer oversized2 = allocate(FAIL_THRESHOLD + 2);
        assertWarnsNotIndexed(IndexContext.TERM_NOT_INDEXED_WARNING, index,
                              () -> execute(superClientState, "INSERT INTO %s (k, v) VALUES (0, ?)", Collections.singletonList(oversized1)));
        assertWarnsNotIndexed(IndexContext.TERM_NOT_INDEXED_WARNING, index,
                              () -> execute(systemClientState, "INSERT INTO %s (k, v) VALUES (1, ?)", Collections.singletonList(oversized2)));
        assertIndexedRows(oversized1, 0);
        assertIndexedRows(oversized2, 0);
    }

    @Test
    public void testMaxTermSizeProperty() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(SAI_MAX_STRING_TERM_SIZE, 2))
        {
            // The property overrides the failure threshold as the max size of an indexed term. The guardrail still
            // applies, and client writes of terms over the max size are rejected rather than left out of the index.
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
            String index = createIndex("CREATE INDEX ON %s (v) USING 'sai'");

            ByteBuffer small = allocate(2048);
            ByteBuffer large = allocate(2049);
            assertWarns(() -> execute("INSERT INTO %s (k, v) VALUES (1, ?)", small), "Value of column 'v' has size 2048");
            assertThatThrownBy(() -> execute("INSERT INTO %s (k, v) VALUES (2, ?)", large))
            .isInstanceOf(InvalidRequestException.class)
            .isNotInstanceOf(GuardrailViolatedException.class)
            .hasMessage("Term of column v exceeds the byte limit for index. Term size 2.001KiB. Max allowed size 2.000KiB.");
            assertFails("v", "INSERT INTO %s (k, v) VALUES (3, ?)", allocate(FAIL_THRESHOLD + 1));
            assertIndexedRows(small, 1);

            // writes the guardrail doesn't apply to are accepted, but their terms over the max size aren't indexed
            assertWarnsNotIndexed(IndexContext.TERM_NOT_INDEXED_WARNING, index,
                                  () -> execute(superClientState, "INSERT INTO %s (k, v) VALUES (4, ?)", Collections.singletonList(large)));
            assertIndexedRows(large, 0);
        }
    }

    @Test
    public void testDisabledGuardrailFallsBackToDefaultMaxTermSize() throws Throwable
    {
        guardrails().setSaiStringTermSizeThreshold(null, null);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        String index = createIndex("CREATE INDEX ON %s (v) USING 'sai'");

        // without a failure threshold, client writes of terms over the default max size are rejected
        assertEquals(IndexContext.MAX_STRING_TERM_SIZE, 8192);
        ByteBuffer max = allocate(IndexContext.MAX_STRING_TERM_SIZE);
        ByteBuffer oversized = allocate(IndexContext.MAX_STRING_TERM_SIZE + 1);
        assertValid("INSERT INTO %s (k, v) VALUES (0, ?)", max);
        assertThatThrownBy(() -> execute("INSERT INTO %s (k, v) VALUES (1, ?)", oversized))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("Term of column v exceeds the byte limit for index");
        assertWarnsNotIndexed(IndexContext.TERM_NOT_INDEXED_WARNING, index,
                              () -> execute(systemClientState, "INSERT INTO %s (k, v) VALUES (1, ?)", Collections.singletonList(oversized)));
        assertIndexedRows(max, 1);
        assertIndexedRows(oversized, 0);
    }

    /**
     * Replacing a term that isn't indexed because of its size, in the same memtable, doesn't warn.
     */
    @Test
    public void testOversizedTermReplaced() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        String index = createIndex("CREATE INDEX ON %s (v) USING 'sai'");

        assertWarnsNotIndexed(IndexContext.TERM_NOT_INDEXED_WARNING, index,
                              () -> execute(superClientState, "INSERT INTO %s (k, v) VALUES (0, ?)", Collections.singletonList(allocate(FAIL_THRESHOLD + 1))));
        assertValid(() -> execute(superClientState, "INSERT INTO %s (k, v) VALUES (0, 'small')"));
        assertEquals(1, rows("SELECT k FROM %s WHERE v = 'small'"));
    }

    /**
     * An oversized term of a primary key column warns when a row with live data enters the memtable, but not for a
     * deletion of the row, nor for an update of the row in the memtable. A write onto a deletion of the row in the
     * memtable is such an update.
     */
    @Test
    public void testOversizedPrimaryKeyTerms() throws Throwable
    {
        for (String memtable : new String[]{ "skiplist", "trie" })
        {
            createTable("CREATE TABLE %s (k int, c text, x int, PRIMARY KEY (k, c)) WITH memtable = '" + memtable + "'");
            String index = createIndex("CREATE INDEX ON %s (c) USING 'sai'");
            checkPrimaryKeyTerm(IndexContext.TERM_NOT_INDEXED_WARNING, index, allocate(FAIL_THRESHOLD + 1));

            try
            {
                createTable("CREATE TABLE %s (k int, c vector<float, 4>, x int, PRIMARY KEY (k, c)) WITH memtable = '" + memtable + "'");
                index = createIndex("CREATE INDEX ON %s (c) USING 'sai' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
                guardrails().setSaiVectorTermSizeThreshold(null, "8B");
                checkPrimaryKeyTerm(IndexContext.VECTOR_NOT_INDEXED_WARNING, index, vectorBytes(1, 2, 3, 4));
            }
            finally
            {
                guardrails().setSaiVectorTermSizeThreshold("16KiB", "32KiB");
            }
        }
    }

    private void checkPrimaryKeyTerm(String format, String index, ByteBuffer c) throws Throwable
    {
        List<ByteBuffer> values = Collections.singletonList(c);
        assertWarnsNotIndexed(format, "c", index, () -> execute(superClientState, "INSERT INTO %s (k, c, x) VALUES (0, ?, 0)", values));
        assertValid(() -> execute(superClientState, "UPDATE %s SET x = 1 WHERE k = 0 AND c = ?", values));

        // the deletion of an absent row in a fresh memtable, then a write of the row onto that deletion
        flush();
        assertValid(() -> execute(superClientState, "DELETE FROM %s WHERE k = 1 AND c = ?", values));
        assertValid(() -> execute(superClientState, "INSERT INTO %s (k, c, x) VALUES (1, ?, 0)", values));
    }

    /**
     * A vector over the max term size warns when the index gets it, but not when it loses to the vector in the memtable.
     */
    @Test
    public void testOversizedVector() throws Throwable
    {
        try
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v vector<float, 4>)");
            String index = createIndex("CREATE INDEX ON %s (v) USING 'sai' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
            String insert = "INSERT INTO %s (k, v) VALUES (?, ?) USING TIMESTAMP ?";
            execute(superClientState, insert, Arrays.asList(ByteBufferUtil.bytes(0), vectorBytes(0, 0, 0, 1), ByteBufferUtil.bytes(10L)));

            // the vectors of 16 bytes are now over the max term size
            guardrails().setSaiVectorTermSizeThreshold(null, "8B");
            assertWarnsNotIndexed(IndexContext.VECTOR_NOT_INDEXED_WARNING, index,
                                  () -> execute(superClientState, insert, Arrays.asList(ByteBufferUtil.bytes(1), vectorBytes(1, 1, 1, 1), ByteBufferUtil.bytes(10L))));

            // at the timestamp of the indexed vector, with a greater value that wins
            assertWarnsNotIndexed(IndexContext.VECTOR_NOT_INDEXED_WARNING, index,
                                  () -> execute(superClientState, insert, Arrays.asList(ByteBufferUtil.bytes(0), vectorBytes(1, 0, 0, 0), ByteBufferUtil.bytes(10L))));

            // older than the vector in the memtable
            assertValid(() -> execute(superClientState, insert, Arrays.asList(ByteBufferUtil.bytes(0), vectorBytes(2, 0, 0, 0), ByteBufferUtil.bytes(5L))));
        }
        finally
        {
            guardrails().setSaiVectorTermSizeThreshold("16KiB", "32KiB");
        }
    }

    private static ByteBuffer vectorBytes(float... values)
    {
        return VectorType.getInstance(FloatType.instance, values.length).decompose(Floats.asList(values));
    }

    /**
     * An analyzed value larger than the max term size, but whose terms are all small, is accepted, and indexed alike in
     * the memtable, in flushed sstables and after compaction.
     */
    @Test
    public void testAnalyzedValueOverMaxTermSizeWithSmallTerms() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        disableCompaction();

        String document = words(FAIL_THRESHOLD + 2000);
        execute("INSERT INTO %s (k, v) VALUES (0, ?)", ByteBufferUtil.bytes(document));
        assertAnalyzedRows("w7", 1);
    }

    /**
     * An analyzed value whose terms add up to the max analyzed size (cassandra.sai.max_analyzed_size_kb) isn't indexed,
     * alike in the memtable, in flushed sstables and after compaction.
     */
    @Test
    public void testAnalyzedValueOverMaxAnalyzedSize() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        String index = createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        disableCompaction();

        // the write is accepted, with a warning that the value isn't indexed, given once by the coordinator and the replica
        String document = words(Math.toIntExact(IndexContext.MAX_ANALYZED_SIZE + 4000));
        assertWarnsNotIndexed(IndexContext.ANALYZED_VALUE_NOT_INDEXED_WARNING, index,
                              () -> execute("INSERT INTO %s (k, v) VALUES (0, ?)", ByteBufferUtil.bytes(document)));
        assertAnalyzedRows("w7", 0);
    }

    /**
     * An analyzed value under the term size warning threshold whose terms add up to the max analyzed size isn't indexed,
     * and the replica warns, for an internal write.
     */
    @Test
    public void testReplicaAnalyzedValueOverMaxAnalyzedSizeInternal() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        String index = createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex' WITH OPTIONS = " + NGRAM_ANALYZER);

        assertWarnsNotIndexed(IndexContext.ANALYZED_VALUE_NOT_INDEXED_WARNING, index,
                              () -> executeInternal("INSERT INTO %s (k, v) VALUES (0, ?)", NGRAM_VALUE));
        assertEquals(1, rows("SELECT k FROM %s WHERE k = 0"));
        assertEquals(0, rows("SELECT k FROM %s WHERE v : 'ab'"));
    }

    /**
     * The same as {@link #testReplicaAnalyzedValueOverMaxAnalyzedSizeInternal}, for a client write applied locally that
     * the coordinator doesn't check.
     */
    @Test
    public void testReplicaAnalyzedValueOverMaxAnalyzedSize() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(SAI_VALIDATE_MAX_TERM_SIZE_AT_COORDINATOR, false))
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
            String index = createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex' WITH OPTIONS = " + NGRAM_ANALYZER);

            assertWarnsNotIndexed(IndexContext.ANALYZED_VALUE_NOT_INDEXED_WARNING, index,
                                  () -> execute("INSERT INTO %s (k, v) VALUES (0, ?)", ByteBufferUtil.bytes(NGRAM_VALUE)));
            assertEquals(1, rows("SELECT k FROM %s WHERE k = 0"));
            assertEquals(0, rows("SELECT k FROM %s WHERE v : 'ab'"));
        }
    }

    /**
     * Replacing or deleting a value that isn't indexed because of its analyzed size, in the same memtable, doesn't warn.
     */
    @Test
    public void testAnalyzedValueOverMaxAnalyzedSizeReplacedOrDeleted() throws Throwable
    {
        for (String memtable : new String[]{ "skiplist", "trie" })
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v text) WITH memtable = '" + memtable + "'");
            String index = createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex' WITH OPTIONS = " + NGRAM_ANALYZER);

            ByteBuffer value = ByteBufferUtil.bytes(NGRAM_VALUE);
            assertWarnsNotIndexed(IndexContext.ANALYZED_VALUE_NOT_INDEXED_WARNING, index,
                                  () -> execute("INSERT INTO %s (k, v) VALUES (0, ?)", value));
            assertValid(() -> execute("INSERT INTO %s (k, v) VALUES (0, ?)", ByteBufferUtil.bytes("ab")));
            assertEquals(memtable, 1, rows("SELECT k FROM %s WHERE v : 'ab'"));

            assertWarnsNotIndexed(IndexContext.ANALYZED_VALUE_NOT_INDEXED_WARNING, index,
                                  () -> execute("INSERT INTO %s (k, v) VALUES (1, ?)", value));
            assertValid(() -> execute(userClientState, "DELETE FROM %s WHERE k = 1"));
            assertEquals(memtable, 0, rows("SELECT k FROM %s WHERE k = 1"));
        }
    }

    /**
     * Raising the analyzed-value limit allows indexing long analyzed text while each individual token remains bounded
     * by sai_string_term_size and cassandra.sai.max_string_term_size_kb.
     */
    @Test
    public void testAnalyzedLimitDecoupledFromSingleTermLimit() throws Throwable
    {
        // Explicit legacy max_analyzed_size_kb keeps exclusive (<) boundary semantics (limit - 1 indexed, limit and limit + 1 skipped)
        try (WithProperties properties = new WithProperties().set(SAI_MAX_ANALYZED_SIZE, 16))
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
            String index = createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'whitespace'}");
            disableCompaction();

            int limit = 16 * 1024;
            String belowLimit = GuardrailSaiAnalyzedValueSizeTest.tokensWithExactBytes("exactunder", limit - 1);
            assertValid("INSERT INTO %s (k, v) VALUES (0, ?)", ByteBufferUtil.bytes(belowLimit));
            assertAnalyzedRows("exactunder", 1);

            String atLimit = GuardrailSaiAnalyzedValueSizeTest.tokensWithExactBytes("exactat", limit);
            assertWarnsNotIndexed(IndexContext.ANALYZED_VALUE_NOT_INDEXED_WARNING, index,
                                  () -> execute("INSERT INTO %s (k, v) VALUES (1, ?)", ByteBufferUtil.bytes(atLimit)));
            assertAnalyzedRows("exactat", 0);

            String overLimit = GuardrailSaiAnalyzedValueSizeTest.tokensWithExactBytes("exactover", limit + 1);
            assertWarnsNotIndexed(IndexContext.ANALYZED_VALUE_NOT_INDEXED_WARNING, index,
                                  () -> execute("INSERT INTO %s (k, v) VALUES (2, ?)", ByteBufferUtil.bytes(overLimit)));
            assertAnalyzedRows("exactover", 0);
        }

        // Raised via legacy system property alone with default (disabled) analyzed guardrail
        try (WithProperties properties = new WithProperties().set(SAI_MAX_ANALYZED_SIZE, 1024))
        {
            verifyAnalyzedLimitDecoupledFromSingleTermLimit();
        }

        // Raised via guardrail thresholds alone
        guardrails().setSaiAnalyzedValueSizeThreshold("512KiB", "1MiB");
        try
        {
            verifyAnalyzedLimitDecoupledFromSingleTermLimit();
        }
        finally
        {
            guardrails().setSaiAnalyzedValueSizeThreshold(null, null);
        }

        // Legacy max_string_term_size_kb governs single terms on analyzed columns even when max_analyzed_size_kb is raised
        try (WithProperties properties = new WithProperties().set(SAI_MAX_ANALYZED_SIZE, 1024)
                                                             .set(SAI_MAX_STRING_TERM_SIZE, 2))
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
            String tokenizedIndex = createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex' WITH OPTIONS = " +
                                                "{'index_analyzer': '{\"tokenizer\": {\"name\": \"standard\", \"args\": {\"maxTokenLength\": \"16384\"}}}'}");
            disableCompaction();

            // 110 KiB of small tokens is indexed under the 1 MiB analyzed limit
            assertValid("INSERT INTO %s (k, v) VALUES (0, ?)", ByteBufferUtil.bytes(words(110 * 1024)));
            assertAnalyzedRows("w7", 1);

            // A 2049-byte token is under sai_string_term_size_fail_threshold (4 KiB) but over max_string_term_size_kb (2 KiB)
            String overPropertyToken = "a".repeat(2049);
            assertThatThrownBy(() -> execute("INSERT INTO %s (k, v) VALUES (1, ?)",
                                             ByteBufferUtil.bytes("beta " + overPropertyToken)))
            .isInstanceOf(InvalidRequestException.class)
            .isNotInstanceOf(GuardrailViolatedException.class)
            .hasMessage("Term of column v exceeds the byte limit for index. Term size 2.001KiB. Max allowed size 2.000KiB.");
            assertWarnsNotIndexed(IndexContext.TERM_NOT_INDEXED_WARNING, tokenizedIndex,
                                  () -> execute(superClientState, "INSERT INTO %s (k, v) VALUES (2, ?)",
                                                Collections.singletonList(ByteBufferUtil.bytes("beta " + overPropertyToken))));
            assertEquals(1, rows("SELECT k FROM %s WHERE v : 'beta'"));
            assertEquals(0, rows("SELECT k FROM %s WHERE v : '" + overPropertyToken + "'"));

            // Non-tokenizing analyzed index also follows max_string_term_size_kb rather than max_analyzed_size_kb
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
            String nonTokenizingIndex = createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex' WITH OPTIONS = {'case_sensitive': 'false'}");
            ByteBuffer atLimit = value(2048);
            ByteBuffer overLimit = value(2049);
            assertWarns(() -> execute("INSERT INTO %s (k, v) VALUES (0, ?)", atLimit), "Value of column 'v' has size 2048");
            assertThatThrownBy(() -> execute("INSERT INTO %s (k, v) VALUES (1, ?)", overLimit))
            .isInstanceOf(InvalidRequestException.class)
            .isNotInstanceOf(GuardrailViolatedException.class)
            .hasMessage("Term of column v exceeds the byte limit for index. Term size 2.001KiB. Max allowed size 2.000KiB.");
            assertWarnsNotIndexed(IndexContext.TERM_NOT_INDEXED_WARNING, nonTokenizingIndex,
                                  () -> execute(superClientState, "INSERT INTO %s (k, v) VALUES (2, ?)",
                                                Collections.singletonList(overLimit)));
            assertIndexedRows(atLimit, 1);
            assertIndexedRows(overLimit, 0);
        }
    }

    private void verifyAnalyzedLimitDecoupledFromSingleTermLimit() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        String index = createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex' WITH OPTIONS = " +
                                   "{'index_analyzer': '{\"tokenizer\": {\"name\": \"standard\", \"args\": {\"maxTokenLength\": \"16384\"}}}'}");
        disableCompaction();

        // A 110 KiB analyzed document with short tokens is accepted and indexed
        String longDoc = words(110 * 1024);
        assertValid("INSERT INTO %s (k, v) VALUES (0, ?)", ByteBufferUtil.bytes(longDoc));
        assertAnalyzedRows("w7", 1);

        // A single token over sai_string_term_size_fail_threshold inside a long document is still rejected
        String oversizedToken = "a".repeat(FAIL_THRESHOLD + 1);
        String docWithOversizedToken = "alpha " + oversizedToken + " " + words(100 * 1024);
        assertFails("v", "INSERT INTO %s (k, v) VALUES (1, ?)", ByteBufferUtil.bytes(docWithOversizedToken));

        // Superuser bypasses the guardrail failure, but the single oversized token is still skipped while small tokens are indexed
        assertWarnsNotIndexed(IndexContext.TERM_NOT_INDEXED_WARNING, index,
                              () -> execute(superClientState, "INSERT INTO %s (k, v) VALUES (2, ?)",
                                            Collections.singletonList(ByteBufferUtil.bytes(docWithOversizedToken))));
        assertEquals(1, rows("SELECT k FROM %s WHERE v : 'alpha'"));
        assertEquals(0, rows("SELECT k FROM %s WHERE v : '" + oversizedToken + "'"));
    }

    /** Checks that the write gives exactly the warning of the given format that a value of v isn't indexed. */
    private void assertWarnsNotIndexed(String format, String index, CheckedFunction write) throws Throwable
    {
        assertWarnsNotIndexed(format, "v", index, write);
    }

    private void assertWarnsNotIndexed(String format, String column, String index, CheckedFunction write) throws Throwable
    {
        ClientWarn.instance.captureWarnings();
        try
        {
            write.apply();
            assertThat(ClientWarn.instance.getWarnings()).containsExactly(String.format(format, column, keyspace(), index));
            listener.assertNotWarned();
            listener.assertNotFailed();
        }
        finally
        {
            ClientWarn.instance.resetWarnings();
            listener.clear();
        }
    }

    /**
     * Analyzers whose terms are at most 3 times as large as the value: a value under the thresholds by that bound is
     * accepted silently, and larger values get the warnings and rejections of their terms.
     */
    @Test
    public void testAnalyzedTermsBoundedByValueSize() throws Throwable
    {
        String standardTokenizer = "{'index_analyzer': '{\"tokenizer\": {\"name\": \"standard\", " +
                                   "\"args\": {\"maxTokenLength\": \"2000\"}}, \"filters\": [{\"name\": \"lowercase\"}]}'}";
        for (String options : new String[]{ standardTokenizer, "{'case_sensitive': 'false'}" })
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
            createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex' WITH OPTIONS = " + options);

            // a word of U+023A (2 bytes each) is a term of U+2C65 (3 bytes each)
            String query = "INSERT INTO %s (k, v) VALUES (0, ?)";
            assertValid(query, word('\u023A', WARN_THRESHOLD / 6));
            assertValid(query, word('\u023A', WARN_THRESHOLD / 3));
            int warned = 3 * (WARN_THRESHOLD / 3 + 1);
            assertWarns(() -> execute(query, word('\u023A', WARN_THRESHOLD / 3 + 1)),
                        String.format("Value of column 'v' has size %s, this exceeds the warning threshold of %s.", warned, WARN_THRESHOLD));
            int failed = 3 * (FAIL_THRESHOLD / 3 + 1);
            assertFails(() -> execute(query, word('\u023A', FAIL_THRESHOLD / 3 + 1)),
                        String.format("Value of column 'v' has size %s, this exceeds the failure threshold of %s.", failed, FAIL_THRESHOLD));
        }
    }

    private static ByteBuffer word(char letter, int length)
    {
        return ByteBufferUtil.bytes(String.valueOf(letter).repeat(length));
    }

    /**
     * A value of a non-tokenizing analyzed index (case_sensitive, normalize) is a single term, so it is only bounded by
     * the max term size, not by the max analyzed size (8KiB), with the default thresholds (failure over 8KiB) and with
     * a raised failure threshold.
     */
    @Test
    public void testNonTokenizingAnalyzedValueSizes() throws Throwable
    {
        int[] sizes = { 8191, 8192, 10000 };
        for (String options : new String[]{ "{'case_sensitive': 'false'}", "{'normalize': 'true'}" })
        {
            for (int failThreshold : new int[]{ 8192, 16384 })
            {
                guardrails().setSaiStringTermSizeThreshold("1KiB", failThreshold + "B");
                createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
                createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex' WITH OPTIONS = " + options);
                disableCompaction();

                for (int i = 0; i < sizes.length; i++)
                {
                    ByteBuffer value = value(sizes[i]);
                    String query = "INSERT INTO %s (k, v) VALUES (" + i + ", ?)";
                    if (sizes[i] > failThreshold)
                        assertThatThrownBy(() -> execute(query, value)).isInstanceOf(GuardrailViolatedException.class);
                    else
                        execute(query, value);
                }

                String description = options + " with a failure threshold of " + failThreshold + ": ";
                assertValueRows(description + "memtable", sizes, failThreshold);
                flush();
                assertValueRows(description + "flushed", sizes, failThreshold);
                execute(systemClientState, "INSERT INTO %s (k, v) VALUES (100, 'other')");
                flush();
                compact();
                assertValueRows(description + "compacted", sizes, failThreshold);
            }
        }
    }

    private void assertValueRows(String description, int[] sizes, int failThreshold)
    {
        for (int size : sizes)
        {
            ResultMessage.Rows rows = (ResultMessage.Rows) execute(systemClientState, "SELECT k FROM %s WHERE v = ?",
                                                                   Collections.singletonList(value(size)));
            assertEquals(description + ", value of " + size + " bytes", size > failThreshold ? 0 : 1, rows.result.size());
        }
    }

    private static ByteBuffer value(int size)
    {
        byte[] bytes = new byte[size];
        Arrays.fill(bytes, (byte) 'a');
        return ByteBuffer.wrap(bytes);
    }

    private static String words(int size)
    {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; sb.length() < size; i++)
            sb.append('w').append(i).append(' ');
        return sb.toString();
    }

    /** Checks the rows found for the analyzed term in the memtable, a flushed sstable, and after compaction. */
    private void assertAnalyzedRows(String term, int expected) throws Throwable
    {
        String query = "SELECT k FROM %s WHERE v : '" + term + "'";
        assertEquals(expected, rows(query));
        flush();
        assertEquals(expected, rows(query));
        execute(systemClientState, "INSERT INTO %s (k, v) VALUES (1, 'other')");
        flush();
        compact();
        assertEquals(expected, rows(query));
    }

    private int rows(String query)
    {
        return ((ResultMessage.Rows) execute(systemClientState, query)).result.size();
    }

    /**
     * Vectors over the maximum size set by the legacy property are rejected for clients and left out of the index in
     * memtables, flushed sstables and compacted sstables alike.
     */
    @Test
    public void testMaxVectorTermSizeProperty() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(SAI_MAX_VECTOR_TERM_SIZE, 16))
        {
            // no warning threshold, so that a client write is only rejected by the max term size
            guardrails().setSaiVectorTermSizeThreshold(null, "32KiB");
            checkVectorIndexing(20_000, false);
        }
        finally
        {
            guardrails().setSaiVectorTermSizeThreshold("16KiB", "32KiB");
        }
    }

    /** Writes two vectors of the given size in bytes internally, and checks whether they are indexed everywhere. */
    private void checkVectorIndexing(int size, boolean indexed) throws Throwable
    {
        int dimensions = size / Float.BYTES;
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v vector<float, " + dimensions + ">)");
        createIndex("CREATE INDEX ON %s (v) USING 'sai' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        disableCompaction();

        VectorType<Float> type = VectorType.getInstance(FloatType.instance, dimensions);
        ByteBuffer vector = type.decompose(Floats.asList(new float[dimensions]));
        String insert = "INSERT INTO %s (k, v) VALUES (?, ?)";
        String query = "SELECT k FROM %s ORDER BY v ANN OF ? LIMIT 10";

        if (!indexed)
        {
            assertThatThrownBy(() -> execute(insert, ByteBufferUtil.bytes(0), vector))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("Term of column v exceeds the byte limit for index");
        }

        execute(systemClientState, insert, Arrays.asList(ByteBufferUtil.bytes(0), vector));
        assertEquals(indexed ? 1 : 0, rows(query, vector));
        flush();
        assertEquals(indexed ? 1 : 0, rows(query, vector));
        execute(systemClientState, insert, Arrays.asList(ByteBufferUtil.bytes(1), vector));
        flush();
        assertEquals(indexed ? 2 : 0, rows(query, vector));
        compact();
        assertEquals(indexed ? 2 : 0, rows(query, vector));
    }

    private int rows(String query, ByteBuffer value)
    {
        return ((ResultMessage.Rows) execute(systemClientState, query, Collections.singletonList(value))).result.size();
    }

    private void assertValid(String query, ByteBuffer value) throws Throwable
    {
        assertValid(() -> execute(query, value));
    }

    /** Checks the rows the index finds for the value, in the memtable and then in an sstable. */
    private void assertIndexedRows(ByteBuffer value, int expected) throws Throwable
    {
        beforeAndAfterFlush(() -> {
            ResultMessage.Rows rows = (ResultMessage.Rows) execute("SELECT k FROM %s WHERE v = ?", value);
            assertEquals(expected, rows.result.size());
        });
    }
}
