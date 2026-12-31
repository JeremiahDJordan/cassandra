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

package org.apache.cassandra.db.filter;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link BM25Options} and {@link RowFilter.MultiColumnBm25Expression} in {@link ReadCommand}.
 */
public class BM25OptionsTest extends SAITester
{
    private static final String QUERY = "SELECT * FROM %s ORDER BY v BM25 OF 'red green' LIMIT 10";
    private static final String MULTI_QUERY = "SELECT * FROM %s ORDER BY (v ^ 2.0, v2) BM25 OF 'red green' LIMIT 10";

    @Before
    public void setUpVersion()
    {
        SAIUtil.setCurrentVersion(Version.JA);
    }

    @After
    public void resetVersion()
    {
        SAIUtil.resetCurrentVersion();
    }

    @Test
    public void testFromMapAllKeysAndValidation()
    {
        assertThat(BM25Options.fromMap(Collections.emptyMap())).isSameAs(BM25Options.NONE);
        assertThat(BM25Options.NONE.toCQLString()).isEmpty();

        // Type enum parsing (case-insensitive)
        assertThat(BM25Options.Type.fromCql("best_fields_per_word")).isEqualTo(BM25Options.Type.BEST_FIELDS_PER_WORD);
        assertThat(BM25Options.Type.fromCql("BEST_FIELDS")).isEqualTo(BM25Options.Type.BEST_FIELDS);
        assertThat(BM25Options.Type.fromCql("Most_Fields")).isEqualTo(BM25Options.Type.MOST_FIELDS);
        assertThat(BM25Options.Type.fromCql("CROSS_FIELDS")).isEqualTo(BM25Options.Type.CROSS_FIELDS);
        assertThatThrownBy(() -> BM25Options.Type.fromCql("phrase"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("best_fields_per_word, best_fields, most_fields, or cross_fields");

        // minimum() and minimumShouldMatch()
        BM25Options or = BM25Options.fromMap(Map.of("operator", "OR"));
        assertThat(or.minimum()).isEqualTo(1);
        assertThat(or.isDisjunctive()).isTrue();
        assertThat(or.minimumShouldMatch(5)).isEqualTo(1);

        BM25Options pct = BM25Options.fromMap(Map.of("minimum_should_match", "75%"));
        assertThat(pct.minimum()).isEqualTo(-75);
        assertThat(pct.minimumShouldMatch(1)).isEqualTo(1);
        assertThat(pct.minimumShouldMatch(3)).isEqualTo(2);
        assertThat(pct.minimumShouldMatch(4)).isEqualTo(3);

        // most_fields accepts AND and minimum_should_match in BM25Options.fromMap
        BM25Options mostAnd = BM25Options.fromMap(Map.of("type", "most_fields", "operator", "AND"));
        assertThat(mostAnd.type()).isEqualTo(BM25Options.Type.MOST_FIELDS);
        assertThat(mostAnd.isDisjunctive()).isFalse();
        BM25Options mostMsm = BM25Options.fromMap(Map.of("type", "most_fields", "minimum_should_match", "2"));
        assertThat(mostMsm.type()).isEqualTo(BM25Options.Type.MOST_FIELDS);
        assertThat(mostMsm.minimum()).isEqualTo(2);

        for (String t : new String[]{ "best_fields_per_word", "best_fields", "cross_fields" })
        {
            BM25Options opts = BM25Options.fromMap(Map.of("type", t, "tie_breaker", "0.3"));
            assertThat(opts.hasTieBreaker()).isTrue();
            assertThat(opts.tieBreaker()).isEqualTo(0.3f);
            assertThat(opts.hasExplicitType()).isTrue();
        }
        BM25Options negZero = BM25Options.fromMap(Map.of("tie_breaker", "-0.0"));
        assertThat(negZero.hasTieBreaker()).isTrue();
        assertThat(Float.floatToIntBits(negZero.tieBreaker())).isEqualTo(Float.floatToIntBits(0.0f));
        assertThat(negZero).isEqualTo(BM25Options.NONE);

        BM25Options one = BM25Options.fromMap(Map.of("tie_breaker", "1.0"));
        assertThat(one.tieBreaker()).isEqualTo(1.0f);

        // most_fields with a tie_breaker is best_fields with it
        for (String tieBreaker : new String[]{ "0.0", "0.3", "1.0" })
        {
            BM25Options most = BM25Options.fromMap(Map.of("type", "most_fields", "tie_breaker", tieBreaker));
            assertThat(most).isEqualTo(BM25Options.fromMap(Map.of("type", "best_fields", "tie_breaker", tieBreaker)));
            assertThat(most.toCQLString()).contains("'type': 'best_fields'");
        }
        assertThatThrownBy(() -> BM25Options.fromMap(Map.of("type", "most_fields", "tie_breaker", "1.1")))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("tie_breaker must be a number between 0.0 and 1.0");
        for (String badTb : new String[]{ "-0.1", "1.1", "NaN", "Infinity", "-Infinity", "0.5f", "0.5d", "", "abc",
                                          " 0.5", "0.5 ", "+0.5", "0x1p-1", "0X1P-1" })
        {
            assertThatThrownBy(() -> BM25Options.fromMap(Map.of("tie_breaker", badTb)))
                .as("tie_breaker=" + badTb)
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("tie_breaker");
        }

        // fuzziness: AUTO, 0, 1, 2
        BM25Options fuzzyAuto = BM25Options.fromMap(Map.of("fuzziness", "auto"));
        assertThat(fuzzyAuto.hasFuzziness()).isTrue();
        assertThat(fuzzyAuto.isFuzzyAuto()).isTrue();
        assertThat(fuzzyAuto.fuzzinessEdits()).isEqualTo(2);
        assertThat(fuzzyAuto.maxEdits(0)).isEqualTo(0);
        assertThat(fuzzyAuto.maxEdits(1)).isEqualTo(0);
        assertThat(fuzzyAuto.maxEdits(2)).isEqualTo(0);
        assertThat(fuzzyAuto.maxEdits(3)).isEqualTo(1);
        assertThat(fuzzyAuto.maxEdits(5)).isEqualTo(1);
        assertThat(fuzzyAuto.maxEdits(6)).isEqualTo(2);
        assertThat(fuzzyAuto.maxEdits(12)).isEqualTo(2);

        BM25Options fuzzy0 = BM25Options.fromMap(Map.of("fuzziness", "0"));
        assertThat(fuzzy0).isEqualTo(BM25Options.NONE).hasSameHashCodeAs(BM25Options.NONE);
        assertThat(fuzzy0.toCQLString()).isEmpty();
        assertThat(fuzzy0.hasFuzziness()).isFalse();
        assertThat(fuzzy0.fuzzinessEdits()).isZero();
        assertThat(fuzzy0.maxEdits(10)).isZero();

        BM25Options fuzzy1 = BM25Options.fromMap(Map.of("fuzziness", "1"));
        assertThat(fuzzy1.hasFuzziness()).isTrue();
        assertThat(fuzzy1.isFuzzyAuto()).isFalse();
        assertThat(fuzzy1.fuzzinessEdits()).isEqualTo(1);
        assertThat(fuzzy1.maxEdits(1)).isEqualTo(1);
        assertThat(fuzzy1.maxEdits(8)).isEqualTo(1);

        BM25Options fuzzy2 = BM25Options.fromMap(Map.of("fuzziness", "2"));
        assertThat(fuzzy2.hasFuzziness()).isTrue();
        assertThat(fuzzy2.isFuzzyAuto()).isFalse();
        assertThat(fuzzy2.fuzzinessEdits()).isEqualTo(2);
        assertThat(fuzzy2.maxEdits(2)).isEqualTo(2);
        assertThat(fuzzy2).isNotEqualTo(fuzzyAuto);

        for (String badFuzz : new String[]{ "AUTO:3,6", "3", "-1", "+1", "", "true" })
        {
            assertThatThrownBy(() -> BM25Options.fromMap(Map.of("fuzziness", badFuzz)))
                .as("fuzziness=" + badFuzz)
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("fuzziness");
        }

        // prefix_length
        BM25Options withPrefixLen = BM25Options.fromMap(Map.of("fuzziness", "AUTO", "prefix_length", "2"));
        assertThat(withPrefixLen.prefixLength()).isEqualTo(2);
        assertThat(withPrefixLen.hasPrefixLength()).isTrue();
        BM25Options withZeroPrefixLen = BM25Options.fromMap(Map.of("fuzziness", "1", "prefix_length", "0"));
        assertThat(withZeroPrefixLen.prefixLength()).isZero();
        assertThat(withZeroPrefixLen.hasPrefixLength()).isTrue();

        assertThatThrownBy(() -> BM25Options.fromMap(Map.of("prefix_length", "1")))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("prefix_length requires a non-zero fuzziness");
        assertThatThrownBy(() -> BM25Options.fromMap(Map.of("fuzziness", "0", "prefix_length", "0")))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("prefix_length requires a non-zero fuzziness");
        for (String badPl : new String[]{ "-1", "+1", "1.5", "", "21", "100" })
        {
            assertThatThrownBy(() -> BM25Options.fromMap(Map.of("fuzziness", "1", "prefix_length", badPl)))
                .as("prefix_length=" + badPl)
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("prefix_length");
        }
        assertThat(BM25Options.fromMap(Map.of("fuzziness", "1", "prefix_length", "20")).prefixLength()).isEqualTo(20);

        // prefix and max_expansions
        BM25Options prefixTrue = BM25Options.fromMap(Map.of("prefix", "TRUE", "max_expansions", "100"));
        assertThat(prefixTrue.isPrefix()).isTrue();
        assertThat(prefixTrue.hasPatternOptions()).isTrue();
        assertThat(prefixTrue.maxExpansions()).isEqualTo(100);
        assertThat(BM25Options.fromMap(Map.of("prefix", "true", "max_expansions", "1000")).maxExpansions()).isEqualTo(1000);
        BM25Options prefixFalse = BM25Options.fromMap(Map.of("prefix", "false"));
        assertThat(prefixFalse).isEqualTo(BM25Options.NONE).hasSameHashCodeAs(BM25Options.NONE);
        assertThat(prefixFalse.hasPatternOptions()).isFalse();
        assertThat(prefixFalse.toCQLString()).isEmpty();
        BM25Options fuzzyExpansions = BM25Options.fromMap(Map.of("fuzziness", "1", "max_expansions", "25"));
        assertThat(fuzzyExpansions.maxExpansions()).isEqualTo(25);
        assertThat(fuzzyExpansions.hasPatternOptions()).isTrue();
        assertThat(BM25Options.fromMap(Map.of("fuzziness", "AUTO", "max_expansions", "200")).maxExpansions()).isEqualTo(200);

        assertThatThrownBy(() -> BM25Options.fromMap(Map.of("max_expansions", "50")))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("max_expansions requires fuzziness or prefix");
        assertThatThrownBy(() -> BM25Options.fromMap(Map.of("fuzziness", "0", "prefix", "false", "max_expansions", "50")))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("max_expansions requires fuzziness or prefix");
        for (String badMe : new String[]{ "0", "-5", "+10", "abc", "", "1001" })
        {
            assertThatThrownBy(() -> BM25Options.fromMap(Map.of("prefix", "true", "max_expansions", badMe)))
                .as("prefix max_expansions=" + badMe)
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("max_expansions");
        }
        assertThatThrownBy(() -> BM25Options.fromMap(Map.of("fuzziness", "AUTO", "max_expansions", "201")))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("max_expansions");
        assertThatThrownBy(() -> BM25Options.fromMap(Map.of("prefix", "yes")))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("prefix must be true or false");

        // Canonical toCQLString(), equals(), hashCode() across all 8 keys
        Map<String, String> fullA = new LinkedHashMap<>();
        fullA.put("prefix", "true");
        fullA.put("max_expansions", "50");
        fullA.put("prefix_length", "1");
        fullA.put("fuzziness", "auto");
        fullA.put("tie_breaker", "0.25");
        fullA.put("type", "cross_fields");
        fullA.put("minimum_should_match", "75%");
        BM25Options optsA = BM25Options.fromMap(fullA);

        Map<String, String> fullB = new LinkedHashMap<>();
        fullB.put("minimum_should_match", "75%");
        fullB.put("type", "CROSS_FIELDS");
        fullB.put("tie_breaker", "0.25");
        fullB.put("fuzziness", "AUTO");
        fullB.put("prefix_length", "1");
        fullB.put("max_expansions", "50");
        fullB.put("prefix", "TRUE");
        BM25Options optsB = BM25Options.fromMap(fullB);

        assertThat(optsA).isEqualTo(optsB).hasSameHashCodeAs(optsB);
        assertThat(optsA.toCQLString()).isEqualTo(
            "{'minimum_should_match': '75%', 'type': 'cross_fields', 'tie_breaker': '0.25', " +
            "'fuzziness': 'AUTO', 'prefix_length': '1', 'max_expansions': '50', 'prefix': 'true'}");
    }

    @Test
    public void testToCQLString() throws Throwable
    {
        createIndexedTable();

        assertThat(command("").toCQLString(Redaction.NONE)).doesNotContain("bm25_options");
        assertThat(command(" WITH bm25_options = {}").toCQLString(Redaction.NONE)).doesNotContain("bm25_options");
        assertThat(command(" WITH bm25_options = {'operator': 'AND'}").toCQLString(Redaction.NONE)).doesNotContain("bm25_options");
        assertInvalidMessage("bm25_options type is only supported for multi-column BM25 ordering",
                             QUERY + " WITH bm25_options = {'type': 'best_fields_per_word'}");
        assertInvalidMessage("bm25_options type is only supported for multi-column BM25 ordering",
                             QUERY + " WITH bm25_options = {'type': 'best_fields'}");
        assertInvalidMessage("bm25_options type is only supported for multi-column BM25 ordering",
                             QUERY + " WITH bm25_options = {'type': 'most_fields'}");
        assertInvalidMessage("bm25_options type is only supported for multi-column BM25 ordering",
                             QUERY + " WITH bm25_options = {'type': 'cross_fields'}");
        assertInvalidMessage("bm25_options tie_breaker is only supported for multi-column BM25 ordering",
                             QUERY + " WITH bm25_options = {'tie_breaker': '0.3'}");
        assertInvalidMessage("bm25_options tie_breaker is only supported for multi-column BM25 ordering",
                             QUERY + " WITH bm25_options = {'tie_breaker': '0.0'}");
        assertThat(command(" WITH bm25_options = {'fuzziness': '0'}").toCQLString(Redaction.NONE)).doesNotContain("bm25_options");
        assertThat(command(" WITH bm25_options = {'prefix': 'false'}").toCQLString(Redaction.NONE)).doesNotContain("bm25_options");
        for (String options : new String[]{ "{'fuzziness': 'AUTO'}",
                                            "{'fuzziness': '1', 'prefix_length': '1', 'max_expansions': '10'}",
                                            "{'prefix': 'true'}",
                                            "{'fuzziness': '2', 'prefix_length': '2', 'max_expansions': '250', 'prefix': 'true'}" })
        {
            assertThat(command(" WITH bm25_options = " + options).toCQLString(Redaction.NONE)).endsWith("WITH bm25_options = " + options);
            assertThat(command(" WITH bm25_options = " + options).toCQLString(Redaction.REDACT)).endsWith("WITH bm25_options = " + options);
            assertThat(multiCommand(" WITH bm25_options = " + options).toCQLString(Redaction.NONE)).endsWith("WITH bm25_options = " + options);
            assertThat(multiCommand(" WITH bm25_options = " + options).toCQLString(Redaction.REDACT)).endsWith("WITH bm25_options = " + options);
        }

        for (String options : new String[]{ "{'operator': 'OR'}",
                                            "{'minimum_should_match': '2'}",
                                            "{'minimum_should_match': '75%'}" })
        {
            assertThat(command(" WITH bm25_options = " + options).toCQLString(Redaction.NONE)).endsWith("WITH bm25_options = " + options);
            assertThat(command(" WITH bm25_options = " + options).toCQLString(Redaction.REDACT)).endsWith("WITH bm25_options = " + options);
        }

        assertThat(multiCommand("").toCQLString(Redaction.NONE)).contains("ORDER BY (v ^ 2.0, v2) BM25 OF 'red g...");
        assertThat(multiCommand("").toCQLString(Redaction.REDACT)).contains("ORDER BY (v ^ 2.0, v2) BM25 OF ?");
        assertThat(multiCommand(" WITH bm25_options = {'type': 'best_fields_per_word'}").toCQLString(Redaction.NONE)).doesNotContain("bm25_options");
        assertThat(multiCommand(" WITH bm25_options = {'tie_breaker': '0.0'}").toCQLString(Redaction.NONE)).doesNotContain("bm25_options");
        for (String options : new String[]{ "{'type': 'cross_fields'}",
                                            "{'type': 'best_fields'}",
                                            "{'type': 'most_fields'}",
                                            "{'tie_breaker': '0.3'}",
                                            "{'operator': 'OR', 'type': 'cross_fields', 'tie_breaker': '0.5'}",
                                            "{'minimum_should_match': '2', 'type': 'best_fields', 'tie_breaker': '0.25'}",
                                            "{'minimum_should_match': '2', 'type': 'most_fields'}" })
        {
            assertThat(multiCommand(" WITH bm25_options = " + options).toCQLString(Redaction.NONE)).endsWith("WITH bm25_options = " + options);
            assertThat(multiCommand(" WITH bm25_options = " + options).toCQLString(Redaction.REDACT)).endsWith("WITH bm25_options = " + options);
        }
    }

    @Test
    public void testTransport() throws Exception
    {
        createIndexedTable();

        assertThat(command("").rowFilter().bm25Options).isEqualTo(BM25Options.NONE);
        assertTransport("{}", BM25Options.NONE);
        assertTransport("{'operator': 'AND'}", BM25Options.NONE);
        BM25Options or = command(" WITH bm25_options = {'operator': 'OR'}").rowFilter().bm25Options;
        assertTransport("{'operator': 'or'}", or);
        assertTransport("{'minimum_should_match': '1'}", or);
        BM25Options two = command(" WITH bm25_options = {'minimum_should_match': '2'}").rowFilter().bm25Options;
        assertTransport("{'operator': 'OR', 'minimum_should_match': 2}", two);
        BM25Options percentage = command(" WITH bm25_options = {'minimum_should_match': '2%'}").rowFilter().bm25Options;
        assertTransport("{'operator': 'OR', 'minimum_should_match': '2%'}", percentage);

        assertThat(two).isNotEqualTo(or).isNotEqualTo(percentage).isNotEqualTo(BM25Options.NONE);
        assertThat(or).isNotEqualTo(BM25Options.NONE);

        assertMultiTransport("{'type': 'best_fields_per_word'}", BM25Options.NONE);
        assertMultiTransport("{'tie_breaker': '0.0'}", BM25Options.NONE);

        BM25Options bfpwTb = multiCommand(" WITH bm25_options = {'tie_breaker': '0.3'}").rowFilter().bm25Options;
        assertMultiTransport("{'type': 'best_fields_per_word', 'tie_breaker': 0.3}", bfpwTb);

        BM25Options cross = multiCommand(" WITH bm25_options = {'type': 'cross_fields'}").rowFilter().bm25Options;
        assertMultiTransport("{'type': 'CROSS_FIELDS'}", cross);
        BM25Options orCrossTb = multiCommand(" WITH bm25_options = {'operator': 'OR', 'type': 'cross_fields', 'tie_breaker': '0.5'}").rowFilter().bm25Options;
        assertMultiTransport("{'operator': 'or', 'type': 'cross_fields', 'tie_breaker': 0.5}", orCrossTb);

        BM25Options bestFields = multiCommand(" WITH bm25_options = {'type': 'best_fields'}").rowFilter().bm25Options;
        assertMultiTransport("{'type': 'BEST_FIELDS'}", bestFields);
        BM25Options bestFieldsTb = multiCommand(" WITH bm25_options = {'minimum_should_match': '2', 'type': 'best_fields', 'tie_breaker': '0.25'}").rowFilter().bm25Options;
        assertMultiTransport("{'minimum_should_match': 2, 'type': 'best_fields', 'tie_breaker': '0.25'}", bestFieldsTb);

        BM25Options mostFields = multiCommand(" WITH bm25_options = {'type': 'most_fields'}").rowFilter().bm25Options;
        assertMultiTransport("{'type': 'MOST_FIELDS'}", mostFields);
        BM25Options mostFieldsOr = multiCommand(" WITH bm25_options = {'operator': 'OR', 'type': 'most_fields'}").rowFilter().bm25Options;
        assertMultiTransport("{'operator': 'or', 'type': 'most_fields'}", mostFieldsOr);

        assertThat(cross).isNotEqualTo(BM25Options.NONE).isNotEqualTo(bestFields).isNotEqualTo(mostFields).isNotEqualTo(bfpwTb);

        // DS 24 round-trip for fuzzy and prefix options on single-column and multi-column commands.
        assertSingleTransportDS24("{'fuzziness': 'AUTO'}", BM25Options.fromMap(Map.of("fuzziness", "AUTO")));
        assertSingleTransportDS24("{'fuzziness': '1', 'prefix_length': '2', 'max_expansions': '40'}",
                                  BM25Options.fromMap(Map.of("fuzziness", "1", "prefix_length", "2", "max_expansions", "40")));
        assertSingleTransportDS24("{'fuzziness': '2', 'prefix_length': '0', 'prefix': 'true', 'max_expansions': '500'}",
                                  BM25Options.fromMap(Map.of("fuzziness", "2", "prefix", "true", "max_expansions", "500")));
        assertSingleTransportDS24("{'operator': 'OR', 'prefix': 'true'}",
                                  BM25Options.fromMap(Map.of("operator", "OR", "prefix", "true")));
        assertMultiTransport("{'minimum_should_match': '75%', 'type': 'cross_fields', 'tie_breaker': '0.4', 'fuzziness': 'AUTO', 'prefix_length': '1', 'max_expansions': '150', 'prefix': 'true'}",
                             BM25Options.fromMap(Map.of("minimum_should_match", "75%", "type", "cross_fields", "tie_breaker", "0.4",
                                                        "fuzziness", "AUTO", "prefix_length", "1", "max_expansions", "150", "prefix", "true")));
    }

    @Test
    public void testMultiColumnWireValidationAndVersionGate() throws Exception
    {
        createIndexedTable();
        TableMetadata table = currentTableMetadata();

        // VERSION_DS_23 must refuse multi-column BM25, all non-default types, and tie_breaker.
        for (String opts : new String[]{ "",
                                         " WITH bm25_options = {'operator': 'OR', 'type': 'cross_fields'}",
                                         " WITH bm25_options = {'type': 'best_fields', 'tie_breaker': '0.3'}",
                                         " WITH bm25_options = {'type': 'most_fields'}",
                                         " WITH bm25_options = {'tie_breaker': '0.5'}" })
        {
            ReadCommand multiCmd = multiCommand(opts);
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                assertThatThrownBy(() -> ReadCommand.serializer.serialize(multiCmd, out, MessagingService.VERSION_DS_23))
                    .as(opts)
                    .hasMessageContaining("DS 24");
            }
        }

        // VERSION_DS_23 must refuse single-column fuzzy and prefix options with descriptive messages.
        for (String opts : new String[]{ " WITH bm25_options = {'fuzziness': 'AUTO'}",
                                         " WITH bm25_options = {'fuzziness': '1', 'prefix_length': '1'}",
                                         " WITH bm25_options = {'prefix': 'true'}",
                                         " WITH bm25_options = {'fuzziness': '2', 'prefix': 'true', 'max_expansions': '50'}" })
        {
            ReadCommand cmd = command(opts);
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                assertThatThrownBy(() -> ReadCommand.serializer.serialize(cmd, out, MessagingService.VERSION_DS_23))
                    .as(opts)
                    .hasMessageContaining("DS 24");
            }
        }

        // Corrupt extended BM25Options bytes on the wire must be rejected.
        // Reserved bit 7 set
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeByte(0x80);
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), true))
            {
                assertThatThrownBy(() -> BM25Options.deserialize(in, false, true))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("Unknown bm25_options flags");
            }
        }
        // Invalid type ordinal in bits 0..2
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeByte(5);
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), true))
            {
                assertThatThrownBy(() -> BM25Options.deserialize(in, false, true))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("Invalid bm25_options type ordinal");
            }
        }
        // Invalid tie_breaker values when bit 3 is set
        for (float badTb : new float[]{ 0.0f, -0.1f, 1.1f, Float.NaN, Float.POSITIVE_INFINITY })
        {
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                out.writeByte(BM25Options.Type.BEST_FIELDS.ordinal() | 0x08);
                out.writeFloat(badTb);
                try (DataInputBuffer in = new DataInputBuffer(out.buffer(), true))
                {
                    assertThatThrownBy(() -> BM25Options.deserialize(in, false, true))
                        .isInstanceOf(IOException.class)
                        .hasMessageContaining("tie_breaker");
                }
            }
        }
        // tie_breaker combined with most_fields
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeByte(BM25Options.Type.MOST_FIELDS.ordinal() | 0x08);
            out.writeFloat(0.25f);
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), true))
            {
                assertThatThrownBy(() -> BM25Options.deserialize(in, false, true))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("most_fields");
            }
        }
        // Invalid fuzziness code when bit 4 is set
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeByte(0x10);
            out.writeByte(3);
            out.writeUnsignedVInt32(0);
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), true))
            {
                assertThatThrownBy(() -> BM25Options.deserialize(in, false, true))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("Invalid bm25_options fuzziness code");
            }
        }
        // Out-of-range prefix_length when bit 4 is set
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeByte(0x10);
            out.writeByte(0);
            out.writeUnsignedVInt32(BM25Options.MAX_PREFIX_LENGTH + 1);
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), true))
            {
                assertThatThrownBy(() -> BM25Options.deserialize(in, false, true))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("prefix_length");
            }
        }
        // max_expansions without fuzziness or prefix
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeByte(0x40);
            out.writeUnsignedVInt32(10);
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), true))
            {
                assertThatThrownBy(() -> BM25Options.deserialize(in, false, true))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("max_expansions requires fuzziness or prefix");
            }
        }
        // Out-of-range max_expansions for fuzzy-only and prefix
        for (int badExpansions : new int[]{ 0, BM25Options.MAX_FUZZY_EXPANSIONS + 1 })
        {
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                out.writeByte(0x10 | 0x40);
                out.writeByte(1);
                out.writeUnsignedVInt32(0);
                out.writeUnsignedVInt32(badExpansions);
                try (DataInputBuffer in = new DataInputBuffer(out.buffer(), true))
                {
                    assertThatThrownBy(() -> BM25Options.deserialize(in, false, true))
                        .isInstanceOf(IOException.class)
                        .hasMessageContaining("max_expansions");
                }
            }
        }
        for (int badExpansions : new int[]{ 0, BM25Options.MAX_PREFIX_EXPANSIONS + 1 })
        {
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                out.writeByte(0x20 | 0x40);
                out.writeUnsignedVInt32(badExpansions);
                try (DataInputBuffer in = new DataInputBuffer(out.buffer(), true))
                {
                    assertThatThrownBy(() -> BM25Options.deserialize(in, false, true))
                        .isInstanceOf(IOException.class)
                        .hasMessageContaining("max_expansions");
                }
            }
        }

        // Duplicate column names on the wire must be rejected.
        ColumnMetadata v = table.getColumn(ByteBufferUtil.bytes("v"));
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            writeRawMultiBm25Wire(out, v, v, 2.0f, 1.0f, ByteBufferUtil.bytes("hello"));
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), true))
            {
                assertThatThrownBy(() -> RowFilter.Expression.serializer.deserialize(in, MessagingService.VERSION_DS_24, table, null))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("Duplicate column");
            }
        }

        // Out-of-bounds weights on the wire must be rejected.
        ColumnMetadata v2 = table.getColumn(ByteBufferUtil.bytes("v2"));
        for (float badWeight : new float[]{ 0.0f, -1.0f, 0.009f, 100.01f, Float.NaN, Float.POSITIVE_INFINITY })
        {
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                writeRawMultiBm25Wire(out, v, v2, badWeight, 1.0f, ByteBufferUtil.bytes("hello"));
                try (DataInputBuffer in = new DataInputBuffer(out.buffer(), true))
                {
                    assertThatThrownBy(() -> RowFilter.Expression.serializer.deserialize(in, MessagingService.VERSION_DS_24, table, null))
                        .isInstanceOf(IOException.class)
                        .hasMessageContaining("Invalid BM25 column weight");
                }
            }
        }
    }

    @Test
    public void testReplicaRefusesMultiColumnOptionsOnSingleColumn()
    {
        createIndexedTable();
        SecondaryIndexManager indexManager = getCurrentColumnFamilyStore().indexManager;

        RowFilter filter = command("").rowFilter();
        assertThat(Orderer.from(indexManager, filter.withBM25Options(BM25Options.fromMap(Map.of("operator", "OR")))).isBM25()).isTrue();
        assertThat(Orderer.from(indexManager, filter.withBM25Options(BM25Options.fromMap(Map.of("fuzziness", "AUTO")))).isBM25()).isTrue();
        assertThat(Orderer.from(indexManager, filter.withBM25Options(BM25Options.fromMap(Map.of("prefix", "true")))).isBM25()).isTrue();
        for (Map<String, String> options : List.of(Map.of("type", "cross_fields"),
                                                   Map.of("type", "best_fields"),
                                                   Map.of("type", "most_fields"),
                                                   Map.of("tie_breaker", "0.3")))
        {
            assertThatThrownBy(() -> Orderer.from(indexManager, filter.withBM25Options(BM25Options.fromMap(options))))
                .as(options.toString())
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("is only supported for multi-column BM25 ordering");
        }
    }

    private static void writeRawMultiBm25Wire(DataOutputBuffer out,
                                              ColumnMetadata first,
                                              ColumnMetadata second,
                                              float firstWeight,
                                              float secondWeight,
                                              ByteBuffer queryValue) throws IOException
    {
        out.writeByte(RowFilter.Expression.Kind.MULTI_BM25.getVal());
        ByteBufferUtil.writeWithShortLength(first.name.bytes, out);
        Operator.BM25.writeTo(out);
        ByteBufferUtil.writeWithShortLength(queryValue, out);
        out.writeUnsignedVInt32(2);
        out.writeFloat(firstWeight);
        ByteBufferUtil.writeWithShortLength(second.name.bytes, out);
        out.writeFloat(secondWeight);
    }

    private void createIndexedTable()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text, v2 text) WITH allow_multi_column_bm25 = true");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(v2) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
    }

    private ReadCommand command(String options)
    {
        return parseReadCommand(QUERY + options.replace("%", "%%"));
    }

    private ReadCommand multiCommand(String options)
    {
        return parseReadCommand(MULTI_QUERY + options.replace("%", "%%"));
    }

    private void assertTransport(String options, BM25Options expected) throws Exception
    {
        ReadCommand command = command(" WITH bm25_options = " + options);
        assertThat(command.rowFilter().bm25Options).isEqualTo(expected).hasSameHashCodeAs(expected);

        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            long expectedSize = ReadCommand.serializer.serializedSize(command, MessagingService.VERSION_DS_23);
            ReadCommand.serializer.serialize(command, out, MessagingService.VERSION_DS_23);
            assertThat(out.getLength()).isEqualTo((int) expectedSize);
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), true))
            {
                assertThat(ReadCommand.serializer.deserialize(in, MessagingService.VERSION_DS_23).rowFilter().bm25Options).isEqualTo(expected);
            }
        }
    }

    private void assertSingleTransportDS24(String options, BM25Options expected) throws Exception
    {
        ReadCommand command = command(" WITH bm25_options = " + options);
        assertThat(command.rowFilter().bm25Options).isEqualTo(expected).hasSameHashCodeAs(expected);

        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            long expectedSize = ReadCommand.serializer.serializedSize(command, MessagingService.VERSION_DS_24);
            ReadCommand.serializer.serialize(command, out, MessagingService.VERSION_DS_24);
            assertThat(out.getLength()).isEqualTo((int) expectedSize);
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), true))
            {
                assertThat(ReadCommand.serializer.deserialize(in, MessagingService.VERSION_DS_24).rowFilter().bm25Options).isEqualTo(expected);
            }
        }
    }

    private void assertMultiTransport(String options, BM25Options expected) throws Exception
    {
        ReadCommand command = multiCommand(" WITH bm25_options = " + options);
        assertThat(command.rowFilter().bm25Options).isEqualTo(expected).hasSameHashCodeAs(expected);
        assertThat(command.rowFilter().expressions()).hasSize(1);
        assertThat(command.rowFilter().expressions().get(0)).isInstanceOf(RowFilter.MultiColumnBm25Expression.class);

        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            long expectedSize = ReadCommand.serializer.serializedSize(command, MessagingService.VERSION_DS_24);
            ReadCommand.serializer.serialize(command, out, MessagingService.VERSION_DS_24);
            assertThat(out.getLength()).isEqualTo((int) expectedSize);
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), true))
            {
                ReadCommand deserialized = ReadCommand.serializer.deserialize(in, MessagingService.VERSION_DS_24);
                assertThat(deserialized.rowFilter().bm25Options).isEqualTo(expected);
                assertThat(deserialized.rowFilter().expressions()).hasSize(1);
                assertThat(deserialized.rowFilter().expressions().get(0)).isEqualTo(command.rowFilter().expressions().get(0));
            }
        }
    }
}
