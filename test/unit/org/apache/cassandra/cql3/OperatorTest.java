/*
 * Copyright DataStax, Inc.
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

package org.apache.cassandra.cql3;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.junit.Test;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.assertj.core.api.Assertions;

public class OperatorTest
{
    @Test
    public void testAnalyzedTermOperatorCodes() throws IOException
    {
        Operator[] operators = { Operator.TOKEN_LIKE, Operator.NORMALIZED_LT, Operator.NORMALIZED_LTE, Operator.NORMALIZED_GT,
                                 Operator.NORMALIZED_GTE, Operator.NORMALIZED_ASC, Operator.NORMALIZED_DESC };
        int code = 107;
        for (Operator operator : operators)
        {
            Assertions.assertThat(operator.getValue()).isEqualTo(code);
            try (DataInputBuffer in = new DataInputBuffer(ByteBufferUtil.bytes(code), false))
            {
                Assertions.assertThat(Operator.readFrom(in)).isEqualTo(operator);
            }
            code++;
        }
    }

    @Test
    public void testNegatedPatternOperators() throws IOException
    {
        Map<Operator, Integer> codes = new EnumMap<>(Operator.class);
        codes.put(Operator.NOT_LIKE_PREFIX, 19);
        codes.put(Operator.NOT_LIKE_SUFFIX, 20);
        codes.put(Operator.NOT_LIKE_CONTAINS, 21);
        codes.put(Operator.NOT_LIKE_MATCHES, 22);
        codes.put(Operator.NOT_LIKE, 23);
        codes.put(Operator.NOT_TOKEN_LIKE, 128);
        codes.put(Operator.NOT_REGEX, 129);
        codes.put(Operator.NOT_FUZZY, 130);
        codes.put(Operator.NOT_GEO, 131);
        codes.put(Operator.TOKEN_REGEX, 132);
        codes.put(Operator.TOKEN_FUZZY, 133);
        codes.put(Operator.NOT_TOKEN_REGEX, 134);
        codes.put(Operator.NOT_TOKEN_FUZZY, 135);
        for (Map.Entry<Operator, Integer> entry : codes.entrySet())
        {
            Operator operator = entry.getKey();
            int code = entry.getValue();
            byte[] wireBytes = { (byte) (code >>> 24), (byte) (code >>> 16), (byte) (code >>> 8), (byte) code };
            Assertions.assertThat(operator.getValue()).isEqualTo(code);
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                operator.writeTo(out);
                Assertions.assertThat(out.toByteArray()).containsExactly(wireBytes);
            }
            try (DataInputBuffer in = new DataInputBuffer(wireBytes))
            {
                Assertions.assertThat(Operator.readFrom(in)).isEqualTo(operator);
            }
        }
    }

    @Test
    public void testAnalyzedTerms()
    {
        UTF8Type type = UTF8Type.instance;
        List<ByteBuffer> terms = List.of(type.decompose("red"), type.decompose("shoe"));
        List<ByteBuffer> pattern = List.of(type.decompose("s_oe"));
        Assertions.assertThat(Operator.TOKEN_LIKE.isSatisfiedByAnalyzed(type, terms, pattern)).isTrue();
        Assertions.assertThat(Operator.TOKEN_LIKE.isSatisfiedByAnalyzed(type, terms, List.of(type.decompose("r%e")))).isFalse();
        Assertions.assertThat(Operator.TOKEN_LIKE.isSatisfiedByAnalyzed(type, Collections.emptyList(), pattern)).isFalse();

        List<ByteBuffer> regexPattern = List.of(type.decompose("sh(o|e)+"));
        Assertions.assertThat(Operator.TOKEN_REGEX.isSatisfiedByAnalyzed(type, terms, regexPattern)).isTrue();
        Assertions.assertThat(Operator.TOKEN_REGEX.isSatisfiedByAnalyzed(type, terms, List.of(type.decompose("SH.*")))).isFalse();
        Assertions.assertThat(Operator.TOKEN_REGEX.isSatisfiedByAnalyzed(type, Collections.emptyList(), List.of(type.decompose(".*")))).isFalse();
        Assertions.assertThat(Operator.TOKEN_REGEX.isSatisfiedByAnalyzed(type, List.of(type.decompose("")), List.of(type.decompose(".*")))).isFalse();
        Assertions.assertThat(Operator.TOKEN_REGEX.isSatisfiedByAnalyzed(type, List.of(type.decompose("")), List.of(type.decompose("a?")))).isFalse();
        Assertions.assertThat(Operator.TOKEN_REGEX.isSatisfiedByAnalyzed(type, terms, List.of(type.decompose("")))).isFalse();
        Assertions.assertThat(Operator.NOT_TOKEN_REGEX.isSatisfiedByAnalyzed(type, Collections.emptyList(), List.of(type.decompose(".*")))).isTrue();
        Assertions.assertThat(Operator.NOT_TOKEN_REGEX.isSatisfiedByAnalyzed(type, List.of(type.decompose("")), List.of(type.decompose(".*")))).isTrue();
        Assertions.assertThat(Operator.NOT_TOKEN_REGEX.isSatisfiedByAnalyzed(type, terms, regexPattern)).isFalse();

        List<ByteBuffer> fuzzyPattern = List.of(LikePatterns.fuzzyValue(Operator.TOKEN_FUZZY, type.decompose("sohe"), 1, null));
        Assertions.assertThat(Operator.TOKEN_FUZZY.isSatisfiedByAnalyzed(type, terms, fuzzyPattern)).isTrue();
        Assertions.assertThat(Operator.TOKEN_FUZZY.isSatisfiedByAnalyzed(type, Collections.emptyList(), fuzzyPattern)).isFalse();
        Assertions.assertThat(Operator.NOT_TOKEN_FUZZY.isSatisfiedByAnalyzed(type, terms, fuzzyPattern)).isFalse();
        Assertions.assertThat(Operator.NOT_TOKEN_FUZZY.isSatisfiedByAnalyzed(type, Collections.emptyList(), fuzzyPattern)).isTrue();

        List<ByteBuffer> bound = List.of(type.decompose("a"));
        Assertions.assertThat(Operator.NORMALIZED_GTE.isSatisfiedByAnalyzed(type, bound, bound)).isTrue();
        Assertions.assertThat(Operator.NORMALIZED_LT.isSatisfiedByAnalyzed(type, bound, bound)).isFalse();
        Assertions.assertThat(Operator.NORMALIZED_GT.isSatisfiedByAnalyzed(type, List.of(type.decompose("ab")), bound)).isTrue();
        Assertions.assertThat(Operator.NORMALIZED_LTE.isSatisfiedByAnalyzed(type, List.of(type.decompose("ab")), bound)).isFalse();
    }

    @Test
    public void testAnalyzer()
    {
        // test with a text-based case-insensitive analyzer
        UTF8Type utf8Type = UTF8Type.instance;
        Function<ByteBuffer, List<ByteBuffer>> analyzer = value -> Collections.singletonList(utf8Type.decompose(utf8Type.compose(value).toUpperCase()));
        testAnalyzer(utf8Type, utf8Type.decompose("FOO"), utf8Type.decompose("FOO"), analyzer, true);
        testAnalyzer(utf8Type, utf8Type.decompose("FOO"), utf8Type.decompose("foo"), analyzer, true);
        testAnalyzer(utf8Type, utf8Type.decompose("foo"), utf8Type.decompose("foo"), analyzer, true);
        testAnalyzer(utf8Type, utf8Type.decompose("foo"), utf8Type.decompose("FOO"), analyzer, true);
        testAnalyzer(utf8Type, utf8Type.decompose("foo"), utf8Type.decompose("abc"), analyzer, false);

        // test with an int-based analyzer that decomposes an integer into its digits
        Int32Type intType = Int32Type.instance;

        analyzer = value -> intType.compose(value)
                                   .toString()
                                   .chars()
                                   .boxed()
                                   .map(intType::decompose)
                                   .collect(Collectors.toList());
        testAnalyzer(intType, intType.decompose(123), intType.decompose(123), analyzer, true);
        testAnalyzer(intType, intType.decompose(123), intType.decompose(1), analyzer, true);
        testAnalyzer(intType, intType.decompose(123), intType.decompose(2), analyzer, true);
        testAnalyzer(intType, intType.decompose(123), intType.decompose(3), analyzer, true);
        testAnalyzer(utf8Type, intType.decompose(123), intType.decompose(4), analyzer, false);
        testAnalyzer(utf8Type, intType.decompose(123), intType.decompose(12), analyzer, true);
        testAnalyzer(utf8Type, intType.decompose(123), intType.decompose(23), analyzer, true);
        testAnalyzer(utf8Type, intType.decompose(123), intType.decompose(13), analyzer, true);
        testAnalyzer(utf8Type, intType.decompose(123), intType.decompose(321), analyzer, true);
        testAnalyzer(utf8Type, intType.decompose(123), intType.decompose(1234), analyzer, false);
    }

    private static Index.Analyzer analyzer(Function<ByteBuffer, List<ByteBuffer>> analyzer, ByteBuffer queriedValue)
    {
        return new Index.Analyzer()
        {
            @Override
            public List<ByteBuffer> indexedTokens(ByteBuffer value)
            {
                return analyzer.apply(value);
            }

            @Override
            public List<ByteBuffer> queriedTokens()
            {
                return analyzer.apply(queriedValue);
            }
        };
    }

    private static void testAnalyzer(AbstractType<?> type,
                                     ByteBuffer leftOperand,
                                     ByteBuffer rightOperand,
                                     Function<ByteBuffer, List<ByteBuffer>> analyzingFunction,
                                     boolean shouldBeSatisfied)
    {
        // analyze the operands
        Index.Analyzer analyzer = analyzer(analyzingFunction, rightOperand);
        List<ByteBuffer> indexedTokens = analyzer.indexedTokens(leftOperand);
        List<ByteBuffer> queriedTokens = analyzer.queriedTokens();

        // test that EQ and ANALYZER_MATCHES are satisfied by the same value with an analyzer
        for (Operator operator : Arrays.asList(Operator.EQ, Operator.ANALYZER_MATCHES))
            Assertions.assertThat(operator.isSatisfiedByAnalyzed(type, indexedTokens, queriedTokens)).isEqualTo(shouldBeSatisfied);

        Assertions.assertThat(Operator.NOT_ANALYZER_MATCHES.isSatisfiedByAnalyzed(type, indexedTokens, queriedTokens))
                  .isEqualTo(!shouldBeSatisfied);

        // test that EQ without an analyzer behaves as type-based identity
        Assertions.assertThat(Operator.EQ.isSatisfiedBy(type, leftOperand, rightOperand))
                  .isEqualTo(type.compareForCQL(leftOperand, rightOperand) == 0);

        // test that ANALYZER_MATCHES throws an exception when no analyzer is provided
        Assertions.assertThatThrownBy(() -> Operator.ANALYZER_MATCHES.isSatisfiedBy(type, leftOperand, rightOperand))
                  .isInstanceOf(UnsupportedOperationException.class)
                  .hasMessageContaining(": operation can only be computed by an indexed column with a configured analyzer");

        // test that all other operators don't support the analyzer
        for (Operator operator : Operator.values())
        {
            if (operator == Operator.EQ || operator == Operator.ANALYZER_MATCHES || operator == Operator.NOT_ANALYZER_MATCHES
                || operator.withoutNegation().isTokenPattern() || operator.withoutNegation() == Operator.FUZZY
                || (operator.isNormalized() && !operator.isOrderBy()))
                continue;

            try
            {
                operator.isSatisfiedBy(type, leftOperand, rightOperand);
            }
            catch (Exception e)
            {
                Assertions.assertThatThrownBy(() -> operator.isSatisfiedByAnalyzed(type, indexedTokens, queriedTokens))
                          .isInstanceOf(UnsupportedOperationException.class)
                          .hasMessageContaining(operator + " operation does not support analyzers");
            }
        }
    }
}
