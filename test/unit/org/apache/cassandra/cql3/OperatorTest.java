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

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.assertj.core.api.Assertions;
import org.junit.Test;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.net.MessagingService;

public class OperatorTest
{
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
            if (operator == Operator.EQ || operator == Operator.ANALYZER_MATCHES)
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

    /**
     * {@link Operator#isSerializableFor} must be true exactly for the operators that nodes on each messaging version
     * know with the same binary representation: those of Apache Cassandra 5.0 (0 to 15) below
     * {@link MessagingService#VERSION_60}, those of Apache Cassandra 6.0 (0 to 19) on it, all but BETWEEN on a
     * DataStax 5.0-based version, and all on {@link MessagingService#VERSION_DS_30}.
     */
    @Test
    public void testSerializableFor()
    {
        Set<Operator> apache50Operators = EnumSet.of(Operator.EQ, Operator.GTE, Operator.GT, Operator.LTE, Operator.LT,
                                                     Operator.CONTAINS, Operator.CONTAINS_KEY, Operator.IN, Operator.NEQ,
                                                     Operator.IS_NOT, Operator.LIKE_PREFIX, Operator.LIKE_SUFFIX,
                                                     Operator.LIKE_CONTAINS, Operator.LIKE_MATCHES, Operator.LIKE,
                                                     Operator.ANN);
        Set<Operator> apache60Operators = EnumSet.copyOf(apache50Operators);
        apache60Operators.addAll(EnumSet.of(Operator.NOT_IN, Operator.NOT_CONTAINS, Operator.NOT_CONTAINS_KEY,
                                            Operator.BETWEEN));
        for (Operator operator : Operator.values())
        {
            Assertions.assertThat(operator.isSerializableFor(MessagingService.VERSION_50)).as(operator.name())
                      .isEqualTo(apache50Operators.contains(operator));
            Assertions.assertThat(operator.isSerializableFor(MessagingService.VERSION_60)).as(operator.name())
                      .isEqualTo(apache60Operators.contains(operator));
            Assertions.assertThat(operator.isSerializableFor(MessagingService.VERSION_DS_21)).as(operator.name())
                      .isEqualTo(operator != Operator.BETWEEN);
            Assertions.assertThat(operator.isSerializableFor(MessagingService.VERSION_DS_30)).as(operator.name()).isTrue();
            if (apache50Operators.contains(operator))
                Assertions.assertThat(operator.getValue()).as(operator.name()).isBetween(0, 15);
            if (apache60Operators.contains(operator))
                Assertions.assertThat(operator.getValue()).as(operator.name()).isBetween(0, 19);
        }
    }
}
