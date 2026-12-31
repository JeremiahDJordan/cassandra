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

package org.apache.cassandra.index.json.query;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import com.google.common.base.Strings;
import org.junit.Test;

import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.text.Texts;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class QueryExpressionParserTest
{
    private static final int MAX_NUMBER_LENGTH = 30;

    @Test
    public void testTopLevelKeys() throws Exception
    {
        QueryExpression expression = parse("{}");
        assertThat(expression.filter().kind()).isEqualTo(Filter.Kind.EVERY_DOCUMENT);

        expression = parse("\n{\"filter\": {\"a\": 1}}");
        assertThat(FilterPrinter.print(expression.filter())).isEqualTo("{\"a\":{\"$eq\":1}}");

        assertInvalid("{\"filter\": []}", "Not an object with conditions, at path 'filter'");
        assertInvalid("{\"filter\": null}", "Not an object with conditions, at path 'filter'");
        assertInvalid("{\"filter\": {\"$date\": 5}}", "Not an object with conditions, at path 'filter'");
        assertInvalid("{\"strict\": true}", "Unknown key, at path 'strict'");
        assertInvalid("{\"refresh\": \"wait_for\"}", "Unknown key, at path 'refresh'");
        assertInvalid("{\"Filter\": {}}", "Unknown key, at path 'Filter'");
        assertInvalid("{\"a\": 1}", "Unknown key, at path 'a'");
        assertInvalid("{\"$and\": []}", "Unknown key, at path '$and'");
    }

    @Test
    public void testKeysOfLaterReleases()
    {
        for (String key : List.of("degraded", "after", "skip", "route", "aggs", "verify",
                                  "consistency"))
        {
            // the value is not looked at
            for (String value : List.of("{}", "[]", "true", "1"))
                assertThatThrownBy(() -> parse("{\"" + key + "\": " + value + '}'))
                .isInstanceOf(InvalidExpressionException.class)
                .hasMessageStartingWith("This release does not support ")
                .hasMessageEndingWith(", at path '" + key + '\'');
        }
    }

    @Test
    public void testPhraseBesideAnotherOperator()
    {
        assertInvalidFilter("{\"a\": {\"$phrase\": \"red shoes\", \"$exists\": true}}", "$phrase must be the only operator, at path 'filter.a'");
        assertInvalidFilter("{\"a\": {\"$exists\": true, \"$phrase\": \"red shoes\"}}", "$phrase must be the only operator, at path 'filter.a'");
    }

    @Test
    public void testAnyPosition()
    {
        String error = "Any position of an array can't be in a path, at path '";
        assertInvalidFilter("{\"a.&*\": 1}", error + "filter.a&.&&*'");
        assertInvalidFilter("{\"a.&*.b\": {\"$exists\": true}}", error + "filter.a&.&&*&.b'");
        assertInvalid("{\"sort\": {\"a.&*.b\": 1}}", error + "sort.a&.&&*&.b'");
    }

    @Test
    public void testSortByDigits() throws Exception
    {
        String error = "A sort by an element of an array is only possible for the first one, at position 0";
        assertInvalid("{\"sort\": {\"scores.2024\": 1}}", error + ". The member of an object with the name 2024 is written &=2024, at path 'sort.scores&.2024'");
        assertInvalid("{\"sort\": {\"scores.&2\": 1}}", error + ", at path 'sort.scores&.&&2'");
        assertSort("{\"sort\": {\"scores.&=2024\": 1}}", "scores.&=2024", false);
    }

    /**
     * A document is an object, so its first step has no position.
     */
    @Test
    public void testMarkedFirstStep() throws Exception
    {
        assertFilter("{\"&=2\": 5}", "{\"2\":{\"$eq\":5}}");
        assertSort("{\"sort\": {\"&=2.a\": 1}}", "2.a", false);
        assertInvalidFilter("{\"&2\": 5}", "A document has no positions, at path 'filter.&&2'");
    }

    @Test
    public void testSort() throws Exception
    {
        assertThat(parse("{\"filter\": {}}").sort()).isNull();
        assertThat(parse("{\"sort\": {}}").sort()).isNull();
        assertSort("{\"sort\": {\"a.b\": 1}}", "a.b", false);
        assertSort("{\"sort\": {\"a&.b\": -1.0}, \"filter\": {\"c\": 1}}", "a&.b", true);

        assertInvalid("{\"sort\": [{\"a\": 1}]}", "Not an object with a path, at path 'sort'");
        SortOrder several = parse("{\"sort\": {\"z\": -1, \"a\": 1}}").sort();
        assertThat(several.fields()).extracting(field -> field.path).containsExactly("z", "a");
        assertThat(several.fields()).extracting(field -> field.isDescending).containsExactly(true, false);
        assertInvalid("{\"sort\": {\"a\": 1, \"b\": 0}}", "Neither 1 nor -1, at path 'sort.b'");
        assertInvalid("{\"sort\": {\"a\": 1, \"b\": 1, \"c\": 1, \"d\": 1, \"e\": 1, \"f\": 1, \"g\": 1, \"h\": 1, \"i\": 1}}",
                      "More than 8 sort fields, at path 'sort'");
        assertInvalid("{\"sort\": {\"a\": 1, \"$vector\": [1]}}", "A sort by $vector cannot have other fields, at path 'sort'");
        assertInvalid("{\"sort\": {\"a\": \"words\", \"b\": 1}}", "A sort by text score cannot have other fields, at path 'sort'");
        for (String direction : List.of("0", "2", "true", "null", "[1]"))
            assertInvalid("{\"sort\": {\"a\": " + direction + "}}", "Neither 1 nor -1, at path 'sort.a'");
        assertThatThrownBy(() -> parse("{\"sort\": {\"a&\": 1}}")).isInstanceOf(InvalidExpressionException.class);
        assertInvalid("{\"sort\": {\"\": 1}}", "Empty path, at path 'sort.'");
        assertInvalid("{\"sort\": {\"_id\": 1}}", "This release does not support a sort on _id, at path 'sort._id'");
        assertInvalid("{\"sort\": {\"$lexical\": 1}}", "No sort is possible on this path, at path 'sort.$lexical'");
        assertInvalid("{\"sort\": {\"$vector&.x\": 1}}", "Unknown operator, or path segment that starts with $, at path 'sort.$vector&&&.x'");
        assertInvalid("{\"sort\": {\"$vector.x\": 1}}", "Path below $vector, at path 'sort.$vector&.x'");
    }

    @Test
    public void testSortOptions() throws Exception
    {
        assertSort("{\"sort\": {\"a\": {}}}", "a", false);
        assertSort("{\"sort\": {\"a\": {\"order\": \"desc\"}}}", "a", true);
        SortOrder.Field field = parse("{\"sort\": {\"a\": {\"missing\": \"_last\"}}}").sort().fields().get(0);
        assertInvalid("{\"sort\": {\"$key.id\": {\"missing\": \"_first\"}}}", "A key column always has a value, at path 'sort.$key&.id.missing'");
        assertThat(field.missing).isEqualTo(SortOrder.Missing.LAST);
        assertThat(field.isDescending).isFalse();
        for (String value : List.of("1", "-1", "true", "null", "\"last\"", "[]", "{}"))
        {
            assertInvalid("{\"sort\": {\"a\": {\"order\": " + value + "}}}", "Expected 'asc' or 'desc', at path 'sort.a.order'");
            assertInvalid("{\"sort\": {\"a\": {\"missing\": " + value + "}}}", "Expected '_first' or '_last', at path 'sort.a.missing'");
        }
        assertInvalid("{\"sort\": {\"a\": {\"other\": 1}}}", "Unknown sort option, at path 'sort.a.other'");
    }

    @Test
    public void testSortByVector() throws InvalidExpressionException
    {
        assertThat(parse("{\"sort\": {\"$vector\": [1, -0.5, 2e3]}}").sort().vector()).containsExactly(1f, -0.5f, 2000f);
        // 1 and -0.5, the highest byte first
        assertThat(parse("{\"sort\": {\"$vector\": {\"$binary\": \"P4AAAL8AAAA=\"}}}").sort().vector()).containsExactly(1f, -0.5f);
        assertThat(parse("{\"sort\": {\"a\": 1}}").sort().vector()).isNull();

        for (String invalid : new String[]{ "1", "\"a\"", "[]", "{}", "null" })
            assertInvalid("{\"sort\": {\"$vector\": " + invalid + "}}", "Neither an array of numbers nor an object with $binary, at path 'sort.$vector'");
        assertInvalid("{\"sort\": {\"$vector\": [1, null]}}", "Not a number, at path 'sort.$vector.1'");
        assertInvalid("{\"sort\": {\"$vector\": {\"$binary\": \"P4A=\"}}}", "Not a vector: 2 bytes, and each number has 4, at path 'sort.$vector'");
    }

    @Test
    public void testCandidates() throws InvalidExpressionException
    {
        String sort = "\"sort\": {\"$vector\": [1, 2]}";
        assertThat(parse('{' + sort + '}').sort().candidates()).isZero();
        assertThat(parse('{' + sort + ", \"candidates\": 1}").sort().candidates()).isEqualTo(1);
        SortOrder order = parse("{\"candidates\": 1000, " + sort + '}').sort();
        assertThat(order.candidates()).isEqualTo(1000);
        assertThat(order.vector()).containsExactly(1f, 2f);

        for (String invalid : new String[]{ "0", "-1", "1001", "4294967297", "1e30", "300.5", "\"300\"", "null", "true", "[300]", "{}" })
            assertInvalid('{' + sort + ", \"candidates\": " + invalid + '}', "Not an integer from 1 to 1000, at path 'candidates'");
        for (String other : new String[]{ "", "\"sort\": {}, ", "\"sort\": {\"a\": 1}, " })
            assertInvalid('{' + other + "\"candidates\": 300}", "Only a sort by $vector has candidates, at path 'candidates'");
    }

    @Test
    public void testTextOfAStatement() throws Exception
    {
        String nonce = "00112233445566778899aabbccddeeff";
        String other = Strings.repeat("a", 32);
        for (String prefix : List.of("1:" + nonce, "1:" + nonce + ':' + other, "2:" + nonce, "1:", "12:abc"))
            assertThatThrownBy(() -> parse(prefix + "{}")).isInstanceOf(InvalidExpressionException.class)
                                                          .hasMessageContaining("identity of an index")
                                                          .hasMessageNotContaining(prefix);
        assertThatThrownBy(() -> parse("1")).hasMessageContaining("not an object");
        assertThatThrownBy(() -> parse(":{}")).hasMessageContaining("not valid JSON");

        String max = '{' + Strings.repeat(" ", 65_501 - 2) + '}';
        assertThat(parse(max).filter().kind()).isEqualTo(Filter.Kind.EVERY_DOCUMENT);
        assertThatThrownBy(() -> parse('{' + Strings.repeat(" ", 65_502 - 2) + 'x'))
        .isInstanceOf(InvalidExpressionException.class)
        .hasMessage("The expression has 65502 bytes, more than 65501");
    }

    private static void assertSort(String expression, String path, boolean isDescending) throws Exception
    {
        SortOrder sort = parse(expression).sort();
        assertThat(sort.path()).isEqualTo(path);
        assertThat(sort.isDescending()).isEqualTo(isDescending);
    }

    @Test
    public void testText()
    {
        assertInvalid("", "The text is empty");
        assertInvalid("  ", "The text is empty");
        assertInvalid("[]", "The root of the JSON is not an object");
        assertInvalid("{} {}", "The JSON is followed by more text");
        assertInvalid("{\"filter\": {\"a\": secret}}",
                      "The text is not valid JSON, at line 1, column 18");
        assertInvalid("\ufeff{}", "The text is not valid JSON, at line 1, column 1");
        assertThatThrownBy(() -> parse(ByteBuffer.wrap(new byte[]{ '{', (byte) 0xC0, (byte) 0x80, '}' })))
        .isInstanceOf(InvalidExpressionException.class).hasMessage("The text is not valid UTF-8");
    }

    @Test
    public void testDuplicateKeys()
    {
        assertInvalid("{\"sort\": {}, \"sort\": {}}", "Duplicate member name, at path 'sort'");
        assertInvalidFilter("{\"a\": 1, \"a\": 1}", "Duplicate member name, at path 'filter.a'");
        assertInvalidFilter("{\"$or\": [{\"a\": {\"$gt\": 1, \"$gt\": 2}}]}",
                            "Duplicate member name, at path 'filter.$or.0.a.$gt'");
        assertInvalidFilter("{\"a\": [{\"x\": 1, \"\\u0078\": 2}]}", "Duplicate member name, at path 'filter.a.0.x'");
        assertInvalidFilter("{\"_id\": {\"x\": 1, \"x\": 2}}", "Duplicate member name, at path 'filter._id.x'");
    }

    @Test
    public void testImplicitEquality() throws Exception
    {
        for (String literal : List.of("null", "true", "5", "5.0", "\"x\"", "[]", "[1,[null]]", "{}",
                                      "{\"x\":{\"y\":[]}}",
                                      "{\"$date\":-5}", "{\"$objectId\":\"0123456789abcdef01234567\"}",
                                      "{\"$uuid\":\"01234567-89ab-cdef-0123-456789abcdef\"}",
                                      "{\"x\":{\"$date\":5}}"))
        {
            assertFilter("{\"a\": " + literal + '}', "{\"a\":{\"$eq\":" + literal + "}}");
            assertFilter("{\"a\": {\"$eq\": " + literal + "}}", "{\"a\":{\"$eq\":" + literal + "}}");
            assertFilter("{\"a\": {\"$ne\": " + literal + "}}", "{\"a\":{\"$ne\":" + literal + "}}");
        }
    }

    @Test
    public void testObjectAsOperand()
    {
        assertInvalidFilter("{\"a\": {\"$date\": \"x\"}}", "Invalid value, at path 'filter.a.$date'");
        assertInvalidFilter("{\"a\": {\"$date\": 1.5}}", "Invalid value, at path 'filter.a.$date'");
        assertInvalidFilter("{\"a\": {\"$uuid\": \"x\"}}", "Invalid value, at path 'filter.a.$uuid'");
        assertInvalidFilter("{\"a\": {\"$objectId\": 1}}", "Invalid value, at path 'filter.a.$objectId'");
        assertInvalidFilter("{\"a\": {\"$binary\": \"?\"}}", "Invalid value, at path 'filter.a.$binary'");
        assertInvalidFilter("{\"a\": {\"$binary\": \"AAAA\"}}",
                            "$binary is not accepted in a filter, at path 'filter.a'");

        assertInvalidFilter("{\"a\": {\"$gte \": 5}}", "Unknown operator, at path 'filter.a.$gte '");
        assertInvalidFilter("{\"a\": {\"$gt\": 1, \"x\": 2}}", "Unknown operator, at path 'filter.a.x'");
        assertInvalidFilter("{\"a\": {\"x\": 2, \"$gt\": 1}}", "Unknown operator, at path 'filter.a.x'");
        assertInvalidFilter("{\"a\": {\"$date\": 1, \"$gt\": 1}}", "Unknown operator, at path 'filter.a.$date'");
        for (String operator : List.of("$not", "$and", "$or", "$nor", "$", "$EQ"))
            assertInvalidFilter("{\"a\": {\"" + operator + "\": {\"$gt\": 1}}}",
                                "Unknown operator, at path 'filter.a." + operator + '\'');
    }

    @Test
    public void testLiterals() throws Exception
    {
        // an operator is not a literal
        String message = "Member name that starts with $ in a value, at path 'filter.a.";
        assertInvalidFilter("{\"a\": {\"$in\": [{\"$gt\": 1}]}}", message + "$in.0.$gt'");
        assertInvalidFilter("{\"a\": {\"$eq\": {\"$gt\": 1}}}", message + "$eq.$gt'");
        assertInvalidFilter("{\"a\": {\"x\": {\"$gt\": 1}}}", message + "x.$gt'");
        assertInvalidFilter("{\"a\": [{\"x\": 1, \"$date\": 1}]}", message + "0.$date'");
        assertInvalidFilter("{\"a\": {\"x\": {\"$vector\": 1}}}", message + "x.$vector'");
        assertInvalidFilter("{\"a\": {\"$ne\": [{\"$uuid\": \"x\"}]}}",
                            "Invalid value, at path 'filter.a.$ne.0.$uuid'");
        assertInvalidFilter("{\"a\": {\"$all\": [[{\"$binary\": \"\"}]]}}",
                            "$binary is not accepted in a filter, at path 'filter.a.$all.0.0'");

        // a question mark is not a marker
        assertFilter("{\"a\": \"?\"}", "{\"a\":{\"$eq\":\"?\"}}");
    }

    /**
     * Without this the filter would find the replacement character that a document has.
     */
    @Test
    public void testLoneSurrogate() throws Exception
    {
        assertInvalidFilter("{\"a\": \"\\ud800\"}", "String with a lone surrogate, at path 'filter.a'");
        assertInvalidFilter("{\"a\": {\"$in\": [\"x\", \"\\udc00\\ud800\"]}}",
                            "String with a lone surrogate, at path 'filter.a.$in.1'");
        assertInvalidFilter("{\"_id\": \"\\ud800\"}", "String with a lone surrogate, at path 'filter._id'");
        for (String filter : List.of("{\"\\ud800\": 1}", "{\"a\": {\"\\ud800\": 1}}"))
            assertThatThrownBy(() -> filter(filter)).isInstanceOf(InvalidExpressionException.class);
        // written as characters it is not valid UTF-8
        byte[] raw = "{\"filter\":{\"a\":\"xyz\"}}".getBytes(StandardCharsets.UTF_8);
        int start = new String(raw, StandardCharsets.UTF_8).indexOf('x');
        raw[start] = (byte) 0xED;
        raw[start + 1] = (byte) 0xA0;
        raw[start + 2] = (byte) 0x80;
        assertThatThrownBy(() -> parse(ByteBuffer.wrap(raw))).isInstanceOf(InvalidExpressionException.class)
                                                             .hasMessage("The text is not valid UTF-8");
        assertFilter("{\"a\": \"\\ud83d\\ude00\\ufffd\"}", "{\"a\":{\"$eq\":\"\ud83d\ude00\ufffd\"}}");
    }

    @Test
    public void testUnrepresentableNumbers() throws Exception
    {
        String longNumber = "1" + Strings.repeat("0", MAX_NUMBER_LENGTH);
        String message = "Number out of range, or with more than " + MAX_NUMBER_LENGTH +
                         " characters, at path 'filter.";
        for (String number : List.of("1e400", "-1e400", longNumber))
        {
            assertInvalidFilter("{\"a\": " + number + '}', message + "a'");
            assertInvalidFilter("{\"a\": {\"$lt\": " + number + "}}", message + "a.$lt'");
            assertInvalidFilter("{\"a\": {\"$nin\": [1, " + number + "]}}", message + "a.$nin.1'");
            assertInvalidFilter("{\"a\": {\"x\": [0, {\"y\": " + number + "}]}}", message + "a.x.1.y'");
            assertInvalidFilter("{\"_id\": " + number + '}', message + "_id'");
        }
        assertFilter("{\"a\": " + longNumber.substring(1).replaceFirst("0", "1") + '}',
                     "{\"a\":{\"$eq\":" + longNumber.substring(1).replaceFirst("0", "1") + "}}");
        // the text is kept
        assertFilter("{\"a\": 1.10}", "{\"a\":{\"$eq\":1.10}}");
    }

    @Test
    public void testRanges() throws Exception
    {
        for (String operator : List.of("$gt", "$gte", "$lt", "$lte"))
        {
            for (String literal : List.of("5", "\"x\"", "false", "{\"$date\":5}",
                                          "{\"$uuid\":\"01234567-89ab-cdef-0123-456789abcdef\"}"))
                assertFilter("{\"a\": {\"" + operator + "\": " + literal + "}}",
                             "{\"a\":{\"" + operator + "\":" + literal + "}}");
            for (String literal : List.of("null", "[]", "[1]", "{}", "{\"x\":1}"))
                assertInvalidFilter("{\"a\": {\"" + operator + "\": " + literal + "}}",
                                    "Not a value with an order, at path 'filter.a." + operator + '\'');
        }
        // the conditions that match nothing for another reason than a constant are kept
        for (String filter : List.of("{\"a\":{\"$gt\":{\"$date\":9223372036854775807}}}",
                                     "{\"a\":{\"$size\":3000000000}}",
                                     "{\"_id\":{\"$eq\":\"\"}}"))
            assertFilter(filter, filter);
    }

    @Test
    public void testLists() throws Exception
    {
        assertFilter("{\"a\": {\"$in\": [1, 1, 1.0, null, [2], {}]}}", "{\"a\":{\"$in\":[1,1,1.0,null,[2],{}]}}");
        assertFilter("{\"a\": {\"$nin\": [\"x\"]}}", "{\"a\":{\"$nin\":[\"x\"]}}");
        assertFilter("{\"a\": {\"$all\": [null, [1]]}}", "{\"a\":{\"$all\":[null,[1]]}}");
        for (String operator : List.of("$in", "$nin", "$all"))
        {
            for (String operand : List.of("1", "null", "{}", "\"x\"", "{\"$date\":1}"))
                assertInvalidFilter("{\"a\": {\"" + operator + "\": " + operand + "}}",
                                    "Not an array of values, at path 'filter.a." + operator + '\'');
        }
        assertInvalidFilter("{\"a\": {\"$all\": []}}", "Empty list, at path 'filter.a.$all'");
        assertInvalidFilter("{\"$not\": {\"a\": {\"$all\": []}}}", "Empty list, at path 'filter.$not.a.$all'");
    }

    @Test
    public void testExistsAndSize() throws Exception
    {
        assertFilter("{\"a\": {\"$exists\": true}}", "{\"a\":{\"$exists\":true}}");
        assertFilter("{\"a\": {\"$exists\": false}}", "{\"a\":{\"$exists\":false}}");
        assertInvalidFilter("{\"a\": {\"$exists\": 1}}", "Not a boolean, at path 'filter.a.$exists'");

        for (String size : List.of("0", "-0", "0.0", "1e-400"))
            assertFilter("{\"a\": {\"$size\": " + size + "}}", "{\"a\":{\"$size\":0}}");
        assertFilter("{\"a\": {\"$size\": 1e1}}", "{\"a\":{\"$size\":10}}");
        for (String size : List.of("-1", "0.5", "1e19", "1e400", "\"1\"", "null", "[]", "{\"$date\":1}"))
            assertInvalidFilter("{\"a\": {\"$size\": " + size + "}}",
                                "Not an integer of 0 or more, at path 'filter.a.$size'");
    }

    @Test
    public void testAllTheOperatorsHold() throws Exception
    {
        assertFilter("{\"b\": 1, \"a\": {\"$gt\": 1, \"$lt\": 5, \"$exists\": true}}",
                     "{\"$and\":[{\"b\":{\"$eq\":1}},{\"a\":{\"$gt\":1}}," +
                     "{\"a\":{\"$lt\":5}},{\"a\":{\"$exists\":true}}]}");
        assertFilter("{\"$not\": {\"b\": 1, \"a\": {\"$gt\": 1, \"$lt\": 5}}}",
                     "{\"$or\":[{\"b\":{\"$ne\":1}},{\"$not\":{\"a\":{\"$gt\":1}}},{\"$not\":{\"a\":{\"$lt\":5}}}]}");
    }

    @Test
    public void testLogicalOperators() throws Exception
    {
        assertFilter("{\"$or\": [{\"a\": 1}, {\"b\": 2, \"c\": 3}]}",
                     "{\"$or\":[{\"a\":{\"$eq\":1}},{\"$and\":[{\"b\":{\"$eq\":2}},{\"c\":{\"$eq\":3}}]}]}");
        // groups of the same kind are not merged
        assertFilter("{\"$and\": [{\"a\": 1, \"b\": 2}, {\"c\": 3}]}",
                     "{\"$and\":[{\"$and\":[{\"a\":{\"$eq\":1}},{\"b\":{\"$eq\":2}}]},{\"c\":{\"$eq\":3}}]}");

        for (String operator : List.of("$and", "$or", "$nor"))
        {
            for (String operand : List.of("{}", "null", "1", "{\"a\": 1}"))
                assertInvalidFilter("{\"" + operator + "\": " + operand + '}',
                                    "Not an array of filters, at path 'filter." + operator + '\'');
            for (String member : List.of("[]", "null", "1", "{\"$date\": 1}"))
                assertInvalidFilter("{\"" + operator + "\": [{}, " + member + "]}",
                                    "Not an object with conditions, at path 'filter." + operator + ".1'");
        }
        assertInvalidFilter("{\"$not\": [{}]}", "Not an object with conditions, at path 'filter.$not'");
        for (String operator : List.of("$eq", "$", "$AND"))
            assertInvalidFilter("{\"" + operator + "\": []}",
                                "Unknown operator, or path segment that starts with $, at path 'filter." +
                                operator + '\'');
    }

    @Test
    public void testNor() throws Exception
    {
        assertFilter("{\"$nor\": []}", "{}");
        assertFilter("{\"$not\": {\"$nor\": [{\"a\": 1}, {\"b\": 2}]}}",
                     "{\"$or\":[{\"a\":{\"$eq\":1}},{\"b\":{\"$eq\":2}}]}");
        assertFilter("{\"$nor\": [{\"$not\": {\"a\": 1}}, {\"b\": 2}]}",
                     "{\"$and\":[{\"a\":{\"$eq\":1}},{\"b\":{\"$ne\":2}}]}");
    }

    @Test
    public void testNegation() throws Exception
    {
        assertNegation("{\"a\":{\"$eq\":1}}", "{\"a\":{\"$ne\":1}}");
        assertNegation("{\"a\":{\"$in\":[1,2]}}", "{\"a\":{\"$nin\":[1,2]}}");
        for (String range : List.of("$gt", "$gte", "$lt", "$lte"))
            assertNegation("{\"a\":{\"" + range + "\":1}}", "{\"$not\":{\"a\":{\"" + range + "\":1}}}");
        assertNegation("{\"a\":{\"$exists\":true}}", "{\"a\":{\"$exists\":false}}");
        assertNegation("{\"$vector\":{\"$exists\":true}}", "{\"$vector\":{\"$exists\":false}}");
        assertNegation("{\"$and\":[{\"a\":{\"$eq\":1}},{\"b\":{\"$gt\":2}}]}",
                       "{\"$or\":[{\"a\":{\"$ne\":1}},{\"$not\":{\"b\":{\"$gt\":2}}}]}");
        assertNegation("{}", "{\"$or\":[]}");

        Filter.Condition size = (Filter.Condition) filter("{\"$not\": {\"a\": {\"$size\": 2}}}");
        assertThat(size.operator()).isEqualTo(Operator.NOT_SIZE);
        assertThat(size.size(0)).isEqualTo(2);
        Filter.Condition all = (Filter.Condition) filter("{\"$not\": {\"a\": {\"$all\": [1, 2]}}}");
        assertThat(all.operator()).isEqualTo(Operator.NOT_ALL);
        assertThat(all.literals()).hasSize(2);
        assertFilter("{\"$not\": {\"$not\": {\"a\": {\"$size\": 2}}}}", "{\"a\":{\"$size\":2}}");
        assertFilter("{\"$not\": {\"$not\": {\"a\": {\"$all\": [2]}}}}", "{\"a\":{\"$all\":[2]}}");
        for (Operator operator : Operator.values())
            assertThat(operator.negation().negation()).isEqualTo(operator).isNotEqualTo(operator.negation());

        // the $not that is one of several members
        assertFilter("{\"a\": 1, \"$not\": {\"b\": 1, \"$or\": [{\"c\": 1}, {\"$not\": {\"d\": 1}}]}}",
                     "{\"$and\":[{\"a\":{\"$eq\":1}},{\"$or\":[{\"b\":{\"$ne\":1}}," +
                     "{\"$and\":[{\"c\":{\"$ne\":1}},{\"d\":{\"$eq\":1}}]}]}]}");
    }

    @Test
    public void testLike() throws Exception
    {
        assertFilter("{\"a\": {\"$like\": \"x%\"}}", "{\"a\":{\"$like\":\"x%\"}}");
        assertFilter("{\"$not\": {\"a\": {\"$like\": \"%x_\"}}}", "{\"$not\":{\"a\":{\"$like\":\"%x_\"}}}");
        assertFilter("{\"$not\": {\"$not\": {\"a\": {\"$like\": \"_\"}}}}", "{\"a\":{\"$like\":\"_\"}}");
        assertFilter("{\"a\": {\"$like\": \"A%\", \"$ne\": \"AB\"}}",
                     "{\"$and\":[{\"a\":{\"$like\":\"A%\"}},{\"a\":{\"$ne\":\"AB\"}}]}");
        for (String filter : List.of("{\"a\": {\"$like\": \"x!%\", \"$escape\": \"!\"}}",
                                     "{\"a\": {\"$escape\": \"!\", \"$like\": \"x!%\"}}"))
        {
            assertThat(condition(filter).pattern().matches("x%")).isTrue();
            assertThat(condition(filter).pattern().matches("x!")).isFalse();
        }
        // a backslash has no meaning of its own
        assertThat(condition("{\"a\": {\"$like\": \"\\\\%\"}}").pattern().matches("\\x")).isTrue();

        for (String operand : List.of("1", "null", "[\"x\"]", "{}", "{\"$date\":1}"))
            assertInvalidFilter("{\"a\": {\"$like\": " + operand + "}}", "Not a string, at path 'filter.a.$like'");
        assertInvalidFilter("{\"a\": {\"$like\": \"x\", \"$escape\": 1}}", "The escape is not a string, at path 'filter.a.$like'");
        assertInvalidFilter("{\"a\": {\"$eq\": \"x\", \"$escape\": \"!\"}}", "Unknown operator, at path 'filter.a.$escape'");
        for (String operand : List.of("\"\"", "\"%\"", "\"%%\"", "\"x!y\", \"$escape\": \"!\"", "\"x\", \"$escape\": \"!!\""))
            assertThatThrownBy(() -> filter("{\"a\": {\"$like\": " + operand + "}}")).as(operand)
                                                                                 .isInstanceOf(InvalidExpressionException.class)
                                                                                 .hasMessageContaining("at path 'filter.a.$like'");
        assertInvalidFilter("{\"_id\": {\"$like\": \"x%\"}}", "The operator is not accepted on _id, at path 'filter._id.$like'");
        assertInvalidFilter("{\"$vector\": {\"$like\": \"x%\"}}", "Only $exists is accepted on this path, at path 'filter.$vector.$like'");
        assertRejected("{\"a\": {\"$like\": \"x\", \"$ne\": 1}}", new FilterLimits(1_000, 1, 256, 16),
                       "More than 1 operators, at path 'filter.a.$ne'");
        assertAccepted("{\"a\": {\"$like\": \"x\", \"$escape\": \"!\"}}", new FilterLimits(1_000, 1, 256, 16));
    }

    @Test
    public void testRegexp() throws Exception
    {
        assertFilter("{\"a\": {\"$regexp\": \"x.*\"}}", "{\"a\":{\"$regexp\":\"x.*\"}}");
        assertFilter("{\"$not\": {\"a\": {\"$regexp\": \"x+\"}}}", "{\"$not\":{\"a\":{\"$regexp\":\"x+\"}}}");
        assertFilter("{\"$not\": {\"$not\": {\"a\": {\"$regexp\": \"\"}}}}", "{\"a\":{\"$regexp\":\"\"}}");
        assertThat(condition("{\"a\": {\"$regexp\": \"x\\\\.[a-z]\"}}").pattern().matches("x.y")).isTrue();
        assertInvalidFilter("{\"a\": {\"$regexp\": 1}}", "Not a string, at path 'filter.a.$regexp'");
        assertInvalidFilter("{\"a\": {\"$regexp\": \"(a|b)*a(a|b){20}\"}}", "The regular expression is too complex, at path 'filter.a.$regexp'");
        for (String operand : List.of("(a", "(?i)a", "a".repeat(1001)))
            assertThatThrownBy(() -> filter("{\"a\": {\"$regexp\": \"" + operand + "\"}}")).as(operand)
                                                                                       .isInstanceOf(InvalidExpressionException.class)
                                                                                       .hasMessageContaining("at path 'filter.a.$regexp'");
        assertInvalidFilter("{\"_id\": {\"$regexp\": \"x\"}}", "The operator is not accepted on _id, at path 'filter._id.$regexp'");
        for (String operators : List.of("{\"$regex\": \"x\"}", "{\"$options\": \"i\", \"$regex\": \"x\"}"))
            assertInvalidFilter("{\"a\": " + operators + '}',
                                "Unknown operator, use $regexp, which matches the whole string (.*text.* for a part), at path 'filter.a.$regex'");
    }

    @Test
    public void testFuzzy() throws Exception
    {
        assertFilter("{\"a\": {\"$fuzzy\": \"Solara\"}}", "{\"a\":{\"$fuzzy\":\"Solara\"}}");
        assertFilter("{\"$not\": {\"$not\": {\"a\": {\"$fuzzy\": \"Solara\"}}}}", "{\"a\":{\"$fuzzy\":\"Solara\"}}");
        Filter.Condition condition = condition("{\"a\": {\"$fuzzy\": \"Solara\"}}");
        assertThat(condition.pattern().matches("Sollaar")).isTrue();
        assertThat(condition.pattern().matches("solara")).isFalse();
        condition = condition("{\"a\": {\"$fuzzy\": {\"value\": \"Solara\", \"maxEdits\": 1, \"prefixLength\": 0}}}");
        assertThat(condition.pattern().matches("solara")).isTrue();
        assertThat(condition.pattern().matches("Sollaar")).isFalse();

        assertFilter("{\"$not\": {\"a\": {\"$fuzzy\": \"x\"}}}", "{\"$not\":{\"a\":{\"$fuzzy\":\"x\"}}}");
        assertFilter("{\"$nor\": [{\"a\": {\"$fuzzy\": \"x\"}}]}", "{\"$not\":{\"a\":{\"$fuzzy\":\"x\"}}}");
        assertThat(condition("{\"a\": {\"$fuzzy\": {\"value\": \"ab\", \"exactEdits\": true}}}").pattern().matches("ac")).isTrue();
        assertThat(condition("{\"a\": {\"$fuzzy\": {\"value\": \"ab\", \"exactEdits\": false}}}").pattern().matches("ac")).isFalse();
        assertThat(condition("{\"a\": {\"$fuzzy\": {\"near\": \"ab\"}}}").pattern().matches("cd")).isTrue();
        assertThat(condition("{\"a\": {\"$fuzzy\": {\"near\": \"ab\", \"maxEdits\": 0}}}").pattern().matches("ac")).isFalse();
        assertInvalidFilter("{\"a\": {\"$fuzzy\": {\"near\": \"ab\", \"value\": \"a\"}}}", "Not beside near, at path 'filter.a.$fuzzy.value'");
        assertInvalidFilter("{\"a\": {\"$fuzzy\": {\"value\": \"ab\", \"exactEdits\": 1}}}", "Not a boolean, at path 'filter.a.$fuzzy.exactEdits'");
        assertInvalidFilter("{\"a\": {\"$fuzzy\": 1}}", "Not a string, at path 'filter.a.$fuzzy'");
        assertInvalidFilter("{\"a\": {\"$fuzzy\": {}}}", "No value, at path 'filter.a.$fuzzy'");
        assertInvalidFilter("{\"a\": {\"$fuzzy\": {\"value\": null}}}", "Not a string, at path 'filter.a.$fuzzy.value'");
        assertInvalidFilter("{\"a\": {\"$fuzzy\": {\"value\": \"x\", \"edits\": 1}}}", "Unknown option, at path 'filter.a.$fuzzy.edits'");
        for (String edits : List.of("0", "3", "1.5", "\"1\""))
            assertInvalidFilter("{\"a\": {\"$fuzzy\": {\"value\": \"x\", \"maxEdits\": " + edits + "}}}",
                                "Not an integer from 1 to 2, at path 'filter.a.$fuzzy.maxEdits'");
        assertInvalidFilter("{\"a\": {\"$fuzzy\": {\"value\": \"x\", \"prefixLength\": 21}}}",
                            "Not an integer from 0 to 20, at path 'filter.a.$fuzzy.prefixLength'");
        assertThatThrownBy(() -> filter("{\"a\": {\"$fuzzy\": \"\"}}")).isInstanceOf(InvalidExpressionException.class);
        assertInvalidFilter("{\"_id\": {\"$fuzzy\": \"x\"}}", "The operator is not accepted on _id, at path 'filter._id.$fuzzy'");
    }

    @Test
    public void testConditionsOnAnElement() throws Exception
    {
        Filter.Condition condition = (Filter.Condition) filter("{\"a\": {\"$elemMatch\": {\"$lt\": 9, \"$gte\": 3}}}");
        assertThat(condition.operator()).isEqualTo(Operator.ELEM_MATCH);
        assertThat(condition.ranges()).containsExactly(Operator.LT, Operator.GTE);
        assertThat(condition.literals()).hasSize(2);
        assertFilter("{\"$not\": {\"a\": {\"$elemMatch\": {\"$gt\": \"x\"}}}}", "{\"$not\":{\"a\":{\"$elemMatch\":{\"$gt\":\"x\"}}}}");

        String at = ", at path 'filter.a.$elemMatch";
        for (String operand : new String[]{ "{}", "3", "[3]", "null" })
            assertInvalidFilter("{\"a\": {\"$elemMatch\": " + operand + "}}", "Not an object with a condition" + at + "'");
        for (String operands : new String[]{ "\"$ne\": 1", "\"$exists\": 1", "\"$match\": 1", "\"$eq\": 1, \"$gt\": 0", "\"$in\": [1], \"$eq\": 1" })
            assertInvalidFilter("{\"a\": {\"$elemMatch\": {" + operands + "}}}",
                                "This release does not support other conditions on an element than one $eq or $in or a range of $gt, $gte, $lt and $lte" + at + '.' + operands.split("\"")[1] + '\'');
        assertFilter("{\"a\": {\"$elemMatch\": {\"$eq\": null}}}", "{\"a\":{\"$elemMatch\":{\"$in\":[null]}}}");
        assertFilter("{\"$not\": {\"a\": {\"$elemMatch\": {\"$in\": [1, [2]]}}}}", "{\"$not\":{\"a\":{\"$elemMatch\":{\"$in\":[1,[2]]}}}}");
        assertFilter("{\"a\": {\"$elemMatch\": {\"$in\": []}}}", "{\"$or\":[]}");
        assertInvalidFilter("{\"a\": {\"$elemMatch\": {\"$in\": 1}}}", "Not an array of values" + at + ".$in'");
        assertInvalidFilter("{\"a\": {\"$elemMatch\": {\"$gt\": 1, \"$gte\": 2}}}", "A second bound on the same side" + at + ".$gte'");
        assertInvalidFilter("{\"a\": {\"$elemMatch\": {\"$gt\": 1, \"$lt\": \"x\"}}}", "The bounds have different types" + at + ".$lt'");
        String uuid = "{\"$uuid\": \"5b6962dd-3f90-4c93-8f61-eabfa4a803e2\"}";
        assertInvalidFilter("{\"a\": {\"$elemMatch\": {\"$gte\": \"abc\", \"$lt\": " + uuid + "}}}", "The bounds have different types" + at + ".$lt'");
        assertThat(((Filter.Condition) filter("{\"a\": {\"$elemMatch\": {\"$gte\": " + uuid + ", \"$lte\": " + uuid + "}}}")).literals()).hasSize(2);
        String objectId = "{\"$objectId\": \"0123456789abcdef01234567\"}";
        for (String other : List.of("\"0123456789abcdef01234567\"", uuid, "{\"$date\": 1}"))
            assertInvalidFilter("{\"a\": {\"$elemMatch\": {\"$gte\": " + objectId + ", \"$lt\": " + other + "}}}", "The bounds have different types" + at + ".$lt'");
        assertInvalidFilter("{\"a\": {\"$elemMatch\": {\"$gt\": [1]}}}", "Not a value with an order" + at + ".$gt'");
        assertInvalidFilter("{\"a\": {\"$elemMatch\": {\"$gt\": null}}}", "Not a value with an order" + at + ".$gt'");
        assertInvalidFilter("{\"_id\": {\"$elemMatch\": {\"$gt\": 1}}}", "The operator is not accepted on _id, at path 'filter._id.$elemMatch'");
    }

    @Test
    public void testFilterForAnElement() throws Exception
    {
        Filter.ElementMatch match = (Filter.ElementMatch) filter("{\"a.b\": {\"$elemMatch\": {\"x\": 1, \"y\": {\"$exists\": false}}}}");
        assertThat(match.path()).isEqualTo("a.b");
        assertThat(match.segments()).containsExactly("a", "b");
        assertThat(match.asked()).isEqualTo(JsonValue.Kind.OBJECT);
        assertThat(((Filter.ElementMatch) filter("{\"a\": {\"$elemMatch\": {\"&0\": 1, \"&1.x\": 2}}}")).asked()).isEqualTo(JsonValue.Kind.ARRAY);
        assertThat(((Filter.ElementMatch) filter("{\"a\": {\"$elemMatch\": {\"\": {\"$ne\": 1}}}}")).asked()).isNull();
        assertFilter("{\"a\": {\"$elemMatch\": {\"$and\": [{\"x\": 1}, {\"$not\": {\"y\": 2}}]}}}", "{\"a\":{\"$elemMatch\":{\"$and\":[{\"x\":{\"$eq\":1}},{\"y\":{\"$ne\":2}}]}}}");
        assertNegation("{\"a\":{\"$elemMatch\":{\"x\":{\"$eq\":1}}}}", "{\"$not\":{\"a\":{\"$elemMatch\":{\"x\":{\"$eq\":1}}}}}");
        assertFilter("{\"a\": {\"$elemMatch\": {\"x\": {\"$in\": []}}}}", "{\"$or\":[]}");
        assertFilter("{\"$not\": {\"a\": {\"$elemMatch\": {\"x\": {\"$in\": []}}}}}", "{}");
        // a value or a range for the element itself
        assertFilter("{\"a\": {\"$elemMatch\": {\"\": 5}}}", "{\"a\":{\"$elemMatch\":{\"$in\":[5]}}}");
        assertFilter("{\"a\": {\"$elemMatch\": {\"$and\": [{\"\": {\"$gte\": 1}}, {\"\": {\"$lt\": 5}}]}}}", "{\"a\":{\"$elemMatch\":{\"$gte\":1,\"$lt\":5}}}");

        String at = ", at path 'filter.a.$elemMatch";
        for (String mixed : List.of("\"x\": 1, \"\": 2", "\"x\": 1, \"&0\": 2", "\"&0\": 1, \"\": 2"))
            assertInvalidFilter("{\"a\": {\"$elemMatch\": {" + mixed + "}}}", "Conditions on members, on positions and on the element itself can't be in the filter for one element" + at + "'");
        assertInvalidFilter("{\"a\": {\"$elemMatch\": {\"x\": {\"$match\": \"red\"}}}}", "This release does not support words in the filter for an element of an array" + at + ".x.$match'");
        assertInvalidFilter("{\"a\": {\"$elemMatch\": {\"x\": 1, \"$y\": 2}}}", "Unknown operator, or path segment that starts with $" + at + ".$y'");
        // an element of an array has no key
        assertThat(((Filter.ElementMatch) filter("{\"a\": {\"$elemMatch\": {\"_id\": 1}}}")).filter()).isInstanceOf(Filter.Condition.class);
    }

    @Test
    public void testNullAndValues() throws Exception
    {
        for (String operator : List.of("$null", "$hasValue"))
        {
            assertFilter("{\"a\": {\"" + operator + "\": true}}", "{\"a\":{\"" + operator + "\":true}}");
            assertNegation("{\"a\":{\"" + operator + "\":true}}", "{\"a\":{\"" + operator + "\":false}}");
            assertInvalidFilter("{\"a\": {\"" + operator + "\": 1}}", "Not a boolean, at path 'filter.a." + operator + '\'');
            assertInvalidFilter("{\"$vector\": {\"" + operator + "\": true}}", "Only $exists is accepted on this path, at path 'filter.$vector." + operator + '\'');
        }
        assertFilter("{\"_id\": {\"$null\": true}}", "{\"$or\":[]}");
        assertFilter("{\"_id\": {\"$hasValue\": true}}", "{}");
    }

    @Test
    public void testLengthInARange() throws Exception
    {
        assertFilter("{\"a\": {\"$size\": {\"$gte\": 2, \"$lt\": 4}}}", "{\"a\":{\"$size\":{\"$gte\":2,\"$lt\":4}}}");
        assertFilter("{\"$not\": {\"a\": {\"$size\": {\"$gt\": 2}}}}", "{\"$not\":{\"a\":{\"$size\":{\"$gt\":2}}}}");
        String at = ", at path 'filter.a.$size";
        assertInvalidFilter("{\"a\": {\"$size\": {}}}", "Not an object with a condition" + at + '\'');
        for (String bound : List.of("-1", "1.5", "\"1\"", "null"))
            assertInvalidFilter("{\"a\": {\"$size\": {\"$gt\": " + bound + "}}}", "Not an integer of 0 or more" + at + ".$gt'");
        assertInvalidFilter("{\"a\": {\"$size\": {\"$ne\": 1}}}", "This release does not support other conditions on a length than a number or $gt, $gte, $lt and $lte" + at + ".$ne'");
        assertInvalidFilter("{\"a\": {\"$size\": {\"$gt\": 1, \"$gte\": 2}}}", "A second bound on the same side" + at + ".$gte'");
    }

    @Test
    public void testGeoWithin() throws Exception
    {
        String circle = "{\"a\":{\"$geoWithin\":{\"circle\":{\"center\":{\"lat\":52.37,\"lon\":4.9},\"radius\":2000}}}}";
        assertFilter(circle, circle);
        assertFilter("{\"$not\": {\"$not\": " + circle + "}}", circle);
        assertThat(condition(circle).area().contains(value("{\"lat\": 52.38, \"lon\": 4.9}"))).isTrue();
        assertThat(condition(circle.replace("{\"lat\":52.37,\"lon\":4.9}", "{\"type\":\"Point\",\"coordinates\":[4.9,52.37]}"))
                   .area().contains(value("{\"lat\": 52.38, \"lon\": 4.9}"))).isTrue();
        assertThat(condition("{\"a\":{\"$geoWithin\":{\"circle\":{\"center\":{\"lat\":52.37,\"lon\":4.9},\"radius\":0,\"excludesEdge\":false}}}}")
                   .area().contains(value("{\"lat\": 52.37, \"lon\": 4.9}"))).isTrue();
        assertThat(condition("{\"a\":{\"$geoWithin\":{\"circle\":{\"center\":{\"lat\":52.37,\"lon\":4.9},\"radius\":0,\"excludesEdge\":true}}}}")
                   .area().contains(value("{\"lat\": 52.37, \"lon\": 4.9}"))).isFalse();
        String ring = "[[4.7,52.3],[5.0,52.3],[4.9,52.4],[4.7,52.3]]";
        // in both directions
        for (String corners : List.of(ring, "[[4.7,52.3],[4.9,52.4],[5.0,52.3],[4.7,52.3]]"))
            assertThat(condition(polygon("[" + corners + "]")).area().contains(value("{\"lat\": 52.35, \"lon\": 4.85}"))).isTrue();

        assertFilter("{\"$nor\": [" + circle + "]}", "{\"$not\":" + circle + '}');
        assertInvalidFilter("{\"_id\": " + circle.substring(5), "The operator is not accepted on _id, at path 'filter._id.$geoWithin'");
        for (String operand : List.of("1", "[4.9, 52.37]", "{}", "{\"circle\": {}, \"box\": {}}"))
            assertInvalidGeoWithin(operand, "Not an object with one of circle, box and polygon, at path 'filter.a.$geoWithin'");
        assertInvalidGeoWithin("{\"sphere\": {}}", "Unknown shape, at path 'filter.a.$geoWithin.sphere'");

        String point = "{\"lat\": 1, \"lon\": 2}";
        String notAPoint = "Not a point on the earth: an object with lat and lon in degrees, or a GeoJSON Point, at path ";
        assertInvalidGeoWithin("{\"circle\": 1}", "Not an object with center and radius, at path 'filter.a.$geoWithin.circle'");
        assertInvalidGeoWithin("{\"circle\": {\"radius\": 1}}", "No center, at path 'filter.a.$geoWithin.circle'");
        assertInvalidGeoWithin("{\"circle\": {\"center\": " + point + "}}", "No radius, at path 'filter.a.$geoWithin.circle'");
        assertInvalidGeoWithin("{\"circle\": {\"center\": " + point + ", \"radius\": 1, \"unit\": \"km\"}}", "Unknown option, at path 'filter.a.$geoWithin.circle.unit'");
        assertInvalidGeoWithin("{\"circle\": {\"center\": " + point + ", \"radius\": 1, \"excludesEdge\": 1}}", "Not a boolean, at path 'filter.a.$geoWithin.circle.excludesEdge'");
        assertInvalidGeoWithin("{\"box\": {\"southwest\": " + point + ", \"northeast\": " + point + ", \"excludesEdge\": true}}", "Unknown option, at path 'filter.a.$geoWithin.box.excludesEdge'");
        for (String radius : List.of("-1", "\"1\"", "null"))
            assertInvalidGeoWithin("{\"circle\": {\"center\": " + point + ", \"radius\": " + radius + "}}", "Not a number of meters from 0, at path 'filter.a.$geoWithin.circle.radius'");
        for (String center : List.of("[4.9, 52.37]", "{\"lat\": 95, \"lon\": 2}", "{\"lat\": \"1\", \"lon\": 2}", "{\"lat\": 1, \"lng\": 2}", "{\"type\": \"Point\", \"lat\": 1, \"lon\": 2}"))
            assertInvalidGeoWithin("{\"circle\": {\"center\": " + center + ", \"radius\": 1}}", notAPoint + "'filter.a.$geoWithin.circle.center'");

        assertInvalidGeoWithin("{\"box\": {\"southwest\": " + point + "}}", "No northeast, at path 'filter.a.$geoWithin.box'");
        assertInvalidGeoWithin("{\"box\": {\"southwest\": " + point + ", \"northeast\": {\"lat\": 0, \"lon\": 3}}}",
                               "The southwest corner is north of the northeast one, at path 'filter.a.$geoWithin.box'");

        assertInvalidGeoWithin("{\"polygon\": {\"coordinates\": [" + ring + "]}}", "Not a GeoJSON Polygon, at path 'filter.a.$geoWithin.polygon'");
        assertInvalidFilter(polygon("[]"), "Not an array of rings, at path 'filter.a.$geoWithin.polygon.coordinates'");
        assertInvalidFilter(polygon("[[[0,0],[1,0],[0,0]]]"), "Not an array of at least 4 positions, at path 'filter.a.$geoWithin.polygon.coordinates.0'");
        assertInvalidFilter(polygon("[[[0,0],[1,0],[1,1],[0,1]]]"), "The last position is not the first one, at path 'filter.a.$geoWithin.polygon.coordinates.0'");
        assertInvalidFilter(polygon("[" + ring + ",[[0,0],[1,95],[1,1],[0,0]]]"),
                            "Not a longitude from -180 to 180 and a latitude from -90 to 90, at path 'filter.a.$geoWithin.polygon.coordinates.1.1'");
        String square = "[0,0],[1,0],[1,1],[0,1],[0,0]";
        // crosses itself, repeats a position, has no area, two positions in one place, a hole outside, and one that crosses the first ring
        for (String rings : List.of("[[0,0],[1,1],[1,0],[0,1],[0,0]]", "[[0,0],[1,0],[1,0],[1,1],[0,0]]", "[[0,0],[1,1],[2,2],[0,0]]", "[[0,0],[1,0],[1,1e-10],[1,1],[0,0]]",
                                    "[" + square + "],[[5,5],[6,5],[6,6],[5,5]]", "[" + square + "],[[0.5,0.5],[2,0.5],[2,0.6],[0.5,0.5]]"))
            assertInvalidFilter(polygon("[" + rings + "]"), "Not a valid polygon. A ring touches or crosses itself or another one, has no area, repeats a position or is a hole outside of the " +
                                                            "first ring. Positions closer than about a millimeter count as one, at path 'filter.a.$geoWithin.polygon.coordinates'");
        assertInvalidFilter(polygon("[[[170,0],[-170,0],[-170,10],[170,10],[170,0]]]"),
                            "The edge to this position spans more than 180 degrees of longitude. For an area across the date line use two polygons with $or, for a wider one add a " +
                            "position in the middle of the edge, at path 'filter.a.$geoWithin.polygon.coordinates.0.1'");
        filter(polygon("[[[-180,0],[180,0],[180,10],[-180,10],[-180,0]]]"));

        // what other operands can't have either
        String circleStart = "{\"circle\": {\"center\": " + point + ", \"radius\": ";
        assertInvalidGeoWithin(circleStart + "1e999}}", "Number out of range, or with more than " + MAX_NUMBER_LENGTH + " characters, at path 'filter.a.$geoWithin.circle.radius'");
        assertInvalidGeoWithin(circleStart.replace("\"lon\": 2", "\"lon\": 2, \"height\": 1e999") + "1}}",
                               "Number out of range, or with more than " + MAX_NUMBER_LENGTH + " characters, at path 'filter.a.$geoWithin.circle.center.height'");
        assertInvalidFilter(polygon("[" + ring + "], \"extra\": {\"$binary\": \"AAAA\"}"), "$binary is not accepted in a filter, at path 'filter.a.$geoWithin.polygon.extra'");
        condition(polygon("[" + ring.replace("[5.0,52.3]", "[5.0,52.3,\"high\"]") + "], \"extra\": [1]"));
        StringBuilder corners = new StringBuilder("[[0,0]");
        for (int i = 0; i < 4100; i++)
            corners.append(",[").append(i % 2 + 1).append(',').append(i % 90).append(']');
        assertThatThrownBy(() -> filter(polygon("[" + corners + ",[0,0]]]"))).isInstanceOf(InvalidExpressionException.class).hasMessageContaining("more than 65535");
    }

    private static String polygon(String coordinates)
    {
        return "{\"a\": {\"$geoWithin\": {\"polygon\": {\"type\": \"Polygon\", \"coordinates\": " + coordinates + "}}}}";
    }

    private static JsonValue value(String json) throws Exception
    {
        return condition("{\"a\": {\"$eq\": " + json + "}}").literals().get(0);
    }

    private static void assertInvalidGeoWithin(String operand, String message)
    {
        assertInvalidFilter("{\"a\": {\"$geoWithin\": " + operand + "}}", message);
    }

    @Test
    public void testConstants() throws Exception
    {
        String everything = "{}";
        String nothing = "{\"$or\":[]}";
        String a = "{\"a\":{\"$eq\":1}}";
        for (String filter : List.of("{}", "{\"$and\": []}", "{\"$and\": [{}, {}]}", "{\"a\": {\"$nin\": []}}",
                                     "{\"_id\": {\"$exists\": true}}", "{\"$or\": [" + a + ", {}]}", "{\"$or\": [{}]}",
                                     "{\"$not\": {\"$or\": []}}", "{\"$not\": {\"a\": {\"$in\": []}}}",
                                     "{\"$not\": {\"_id\": {\"$exists\": false}}}", "{\"_id\": {\"$nin\": []}}",
                                     "{\"$not\": {\"$and\": [" + a + ", {\"$or\": []}]}}"))
            assertFilter(filter, everything);
        for (String filter : List.of("{\"$or\": []}", "{\"a\": {\"$in\": []}}", "{\"$not\": {}}",
                                     "{\"_id\": {\"$exists\": false}}", "{\"$and\": [" + a + ", {\"$or\": []}]}",
                                     "{\"a\": 1, \"b\": {\"$in\": []}}", "{\"$not\": {\"$and\": []}}",
                                     "{\"$not\": {\"a\": {\"$nin\": []}}}", "{\"_id\": {\"$in\": []}}",
                                     "{\"$not\": {\"$or\": [" + a + ", {}]}}"))
            assertFilter(filter, nothing);
        // a group of one filter is that filter
        for (String filter : List.of("{\"$and\": [" + a + "]}",
                                     "{\"$or\": [{\"$and\": [" + a + ", {}]}, {\"$or\": []}]}",
                                     "{\"a\": 1, \"_id\": {\"$exists\": true}}", "{\"a\": {\"$eq\": 1, \"$nin\": []}}"))
            assertFilter(filter, a);
    }

    /**
     * Also in a part that does not change the result.
     */
    @Test
    public void testEveryPartIsChecked()
    {
        assertInvalidFilter("{\"$or\": [{}, {\"a\": {\"$gt\": null}}]}",
                            "Not a value with an order, at path 'filter.$or.1.a.$gt'");
        assertInvalidFilter("{\"$and\": [{\"$or\": []}, {\"a\": {\"$size\": -1}}]}",
                            "Not an integer of 0 or more, at path 'filter.$and.1.a.$size'");
        assertInvalidFilter("{\"a&\": {\"$nin\": []}}",
                            "An ampersand must be followed by a dot, an ampersand, a position in an array or = and the digits of a name, at path 'filter.a&&'");
    }

    @Test
    public void testPaths() throws Exception
    {
        assertThat(condition("{\"address.city\": 1}").segments()).containsExactly("address", "city");
        assertThat(condition("{\"a&.b.c&&\": 1}").segments()).containsExactly("a.b", "c&");
        assertThat(condition("{\"a&.b.c&&\": 1}").path()).isEqualTo("a&.b.c&&");
        assertThat(condition("{\"a..\": 1}").segments()).containsExactly("a", "", "");
        assertThat(condition("{\".a\": 1}").segments()).containsExactly("", "a");
        assertThat(condition("{\"a.0.b\": 1}").segments()).containsExactly("a", "0", "b");
        assertThat(condition("{\"a,*\": 1}").segments()).containsExactly("a,*");
        assertThat(condition("{\"a._id\": 1}").segments()).containsExactly("a", "_id");
        assertThat(condition("{\"a$\": 1}").segments()).containsExactly("a$");

        assertInvalidFilter("{\"\": 1}", "Empty path, at path 'filter.'");
        assertInvalidFilter("{\"a&b\": 1}",
                            "An ampersand must be followed by a dot, an ampersand, a position in an array or = and the digits of a name, at path 'filter.a&&b'");
        for (String path : List.of("a.$b", "a.$vector", ".$", "$x.y"))
            assertInvalidFilter("{\"" + path + "\": 1}",
                                "Unknown operator, or path segment that starts with $, at path 'filter." +
                                path.replace(".", "&.") + '\'');
    }

    @Test
    public void testReservedPaths() throws Exception
    {
        for (String path : List.of("$vector", "$vectorize", "$lexical"))
        {
            String place = ", at path 'filter." + path;
            assertFilter("{\"" + path + "\": {\"$exists\": true}}", "{\"" + path + "\":{\"$exists\":true}}");
            assertInvalidStatement("{\"" + path + "\": 1}", "Only $exists is accepted on this path" + place + '\'');
            for (String operator : List.of("\"$eq\": 1", "\"$in\": []", "\"$size\": 1", "\"$all\": [1]", "\"$gt\": 1"))
                assertInvalidStatement("{\"" + path + "\": {" + operator + "}}",
                                    "Only $exists is accepted on this path" + place + '.' +
                                    operator.substring(1, operator.indexOf('"', 1)) + '\'');
            assertThatThrownBy(() -> filter("{\"" + path + ".x\": {\"$exists\": true}}"))
            .isInstanceOf(InvalidExpressionException.class);
        }
        assertInvalidFilter("{\"$vector.0\": {\"$exists\": true}}", "Path below $vector, at path 'filter.$vector&.0'");
    }

    @Test
    public void testId() throws Exception
    {
        for (String operator : List.of("$eq", "$ne", "$gt", "$gte", "$lt", "$lte"))
        {
            assertFilter("{\"_id\": {\"" + operator + "\": 1}}", "{\"_id\":{\"" + operator + "\":1}}");
            assertInvalidFilter("{\"_id\": {\"" + operator + "\": null}}",
                                "null is not accepted on _id, at path 'filter._id." + operator + '\'');
        }
        assertFilter("{\"_id\": {\"$in\": [1, 1.0]}}", "{\"_id\":{\"$in\":[1,1.0]}}");
        assertInvalidFilter("{\"_id\": null}", "null is not accepted on _id, at path 'filter._id'");
        assertInvalidFilter("{\"_id\": {\"$nin\": [1, null]}}",
                            "null is not accepted on _id, at path 'filter._id.$nin.1'");
        assertInvalidFilter("{\"_id\": {\"$size\": 1}}",
                            "The operator is not accepted on _id, at path 'filter._id.$size'");
        assertInvalidFilter("{\"_id\": {\"$all\": [1]}}",
                            "The operator is not accepted on _id, at path 'filter._id.$all'");
        assertInvalidFilter("{\"_id.x\": 1}", "Path below _id, at path 'filter._id&.x'");
        assertInvalidFilter("{\"_id.x\": {\"$exists\": true}}", "Path below _id, at path 'filter._id&.x'");
    }

    @Test
    public void testIdConditions() throws Exception
    {
        assertIdConditions("{\"a\": 1, \"b\": {\"_id\": 1}, \"c._id\": 1}", false);
        assertIdConditions("{\"_id\": 5}", true, "'_id' EQ");
        assertIdConditions("{\"_id\": {\"$gt\": 1, \"$in\": [2, 3], \"$nin\": [], \"$exists\": true}}", true,
                           "'_id' GT", "'_id' IN");
        assertIdConditions("{\"$not\": {\"$or\": [{\"_id\": {\"$ne\": 1}}, {\"_id\": {\"$lt\": 2}}]}}", true,
                           "'_id' EQ", "'_id' NOT_LT");
        // also where they do not change the result
        assertIdConditions("{\"$or\": [{}, {\"_id\": {\"$date\": 1}}]}", true, "'_id' EQ");
        assertIdConditions("{\"$and\": [{\"$or\": []}, {\"_id\": 5}]}", true, "'_id' EQ");
        assertIdConditions("{\"_id\": {\"$exists\": true}}", true);
        assertIdConditions("{\"$not\": {\"_id\": {\"$exists\": true}}}", true);
        assertIdConditions("{\"_id\": {\"$in\": []}}", true);

        QueryExpression expression = parse("{\"filter\": {\"$or\": [{}, {\"_id\": {\"$date\": 1}}]}}");
        assertThat(expression.idConditions().get(0).literals().get(0).kind()).isEqualTo(JsonValue.Kind.DATE);
        assertThatThrownBy(() -> expression.idConditions().clear()).isInstanceOf(UnsupportedOperationException.class);
        QueryExpression single = parse("{\"filter\": {\"_id\": 1}}");
        assertThat(single.idConditions().get(0)).isSameAs(single.filter());
    }

    private static void assertIdConditions(String filter, boolean usesId, String... conditions)
    throws InvalidExpressionException
    {
        QueryExpression expression = parse("{\"filter\": " + filter + '}');
        assertThat(expression.usesId()).as(filter).isEqualTo(usesId);
        List<String> found = new ArrayList<>();
        for (Filter.Condition condition : expression.idConditions())
            found.add(condition.toString());
        assertThat(found).as(filter).containsExactly(conditions);
    }

    @Test
    public void testMaxInValues() throws Exception
    {
        FilterLimits limits = new FilterLimits(2, 64, 256, 16);
        for (String operator : List.of("$in", "$nin", "$all"))
        {
            assertAccepted("{\"a\": {\"" + operator + "\": [1]}}", limits);
            assertAccepted("{\"a\": {\"" + operator + "\": [1, 1]}, \"b\": {\"" + operator + "\": [1, 1]}}", limits);
            assertRejected("{\"a\": {\"" + operator + "\": [1, 1, 1]}}", limits,
                           "List of 3 values, more than 2, at path 'filter.a." + operator + '\'');
        }
        // not in an ordinary array
        assertAccepted("{\"a\": [1, 1, 1]}", limits);
    }

    @Test
    public void testMaxProperties() throws Exception
    {
        FilterLimits limits = new FilterLimits(1_000, 3, 256, 16);
        for (String filter : List.of("{\"a\": 1, \"b\": {\"x\": 1, \"y\": 2, \"z\": 3}}",
                                     "{\"a\": 1, \"b\": {\"$gt\": 1, \"$lt\": 2}}",
                                     "{\"$or\": [{\"a\": 1}, {\"$not\": {\"b\": 1}}, {\"$and\": [{\"c\": 1}]}]}"))
            assertAccepted(filter, limits);
        // counted as written: also what is simplified away
        for (String last : List.of("1", "{\"$nin\": []}"))
            assertRejected("{\"a\": 1, \"b\": {\"$gt\": 1, \"$lt\": 2}, \"c\": " + last + '}', limits,
                           "More than 3 operators, at path 'filter.c" + (last.equals("1") ? "'" : ".$nin'"));
        assertRejected("{\"a\": 1, \"b\": {\"$gt\": 1, \"$lt\": 2}, \"_id\": {\"$exists\": true}}", limits,
                       "More than 3 operators, at path 'filter._id.$exists'");
    }

    @Test
    public void testMaxObjects() throws Exception
    {
        FilterLimits limits = new FilterLimits(1_000, 64, 3, 16);
        assertAccepted("{\"$or\": [{\"a\": {\"$gt\": 1}}, {}]}", limits);
        assertAccepted("{\"$not\": {\"$not\": {\"a\": {\"x\": {}}}}}", limits);
        assertRejected("{\"$or\": [{}, {}, {}]}", limits, "More than 3 filter objects, at path 'filter.$or.2'");
        assertRejected("{\"$not\": {\"$not\": {\"$not\": {}}}}", limits,
                       "More than 3 filter objects, at path 'filter.$not.$not.$not'");
        assertAccepted("{}", new FilterLimits(1_000, 64, 1, 16));
    }

    @Test
    public void testMaxDepth() throws Exception
    {
        FilterLimits limits = new FilterLimits(1_000, 64, 256, 2);
        assertAccepted("{\"$and\": [{\"$not\": {\"a\": 1}}], \"$or\": [{\"$or\": [{\"a\": [[[1]]]}]}]}", limits);
        assertRejected("{\"$and\": [{\"$not\": {\"$or\": []}}]}", limits,
                       "More than 2 nested $and, $or, $nor and $not, at path 'filter.$and.0.$not.$or'");
        assertRejected("{\"$nor\": [{\"$not\": {\"$nor\": []}}]}", limits,
                       "More than 2 nested $and, $or, $nor and $not, at path 'filter.$nor.0.$not.$nor'");
        assertRejected("{\"$not\": {\"$not\": {\"$not\": {}}}}", limits,
                       "More than 2 nested $and, $or, $nor and $not, at path 'filter.$not.$not.$not'");
    }

    @Test
    public void testDefaultLimits() throws Exception
    {
        FilterLimits limits = FilterLimits.DEFAULT;
        assertThat(limits.maxInValues).isEqualTo(1_000);
        assertThat(limits.maxProperties).isEqualTo(256);
        assertThat(limits.maxObjects).isEqualTo(512);
        assertThat(limits.maxDepth).isEqualTo(40);

        String values = Strings.repeat("1,", 999) + '1';
        assertThat(((Filter.Condition) filter("{\"a\":{\"$in\":[" + values + "]}}")).literals()).hasSize(1_000);
        assertInvalidFilter("{\"a\":{\"$in\":[1," + values + "]}}",
                            "List of 1001 values, more than 1000, at path 'filter.a.$in'");

        String operators = Strings.repeat("{\"a\":1,\"b\":2},", 127) + "{\"a\":1,\"b\":2}";
        assertThat(((Filter.Group) filter("{\"$or\":[" + operators + "]}")).members()).hasSize(128);
        assertInvalidFilter("{\"$or\":[" + operators + ",{\"b\":1}]}",
                            "More than 256 operators, at path 'filter.$or.128.b'");

        String objects = Strings.repeat("{},", 510) + "{}";
        assertThat(filter("{\"$and\":[" + objects + "]}").kind()).isEqualTo(Filter.Kind.EVERY_DOCUMENT);
        assertInvalidFilter("{\"$and\":[" + objects + ",{}]}",
                            "More than 512 filter objects, at path 'filter.$and.511'");

        assertThat(FilterPrinter.print(filter(nested("{\"$not\":", 40, "{\"a\":1}", "}"))))
        .isEqualTo("{\"a\":{\"$eq\":1}}");
        assertInvalidFilter(nested("{\"$not\":", 41, "{\"a\":1}", "}"),
                            "More than 40 nested $and, $or, $nor and $not, at path 'filter" + Strings.repeat(".$not", 38) + ".$no...'");
    }

    @Test
    public void testDeepestFilterOnASmallStack() throws Exception
    {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicReference<Filter> parsed = new AtomicReference<>();
        Thread thread = new Thread(null, () -> {
            try
            {
                assertThat(FilterPrinter.print(filter(nested("{\"$not\":", 40, "{\"a\":1}", "}"))))
                .isEqualTo("{\"a\":{\"$eq\":1}}");
                parsed.set(filter(nested("{\"b\":1,\"$or\":[{\"c\":1},", 40, "{\"a\":1,\"d\":1}", "]}")));

                String arrays = nested("[", 996, "", "]");
                assertThat(filter("{\"a\":" + arrays + '}').kind()).isEqualTo(Filter.Kind.CONDITION);
                String longName = "{\"" + Strings.repeat("n", 40_000) + "\":" + nested("[", 990, "1e400", "]") + '}';
                assertThatThrownBy(() -> filter(longName)).isInstanceOf(InvalidExpressionException.class);
                assertThatThrownBy(() -> filter(nested("{\"$not\":", 1_000, "{\"a\":1}", "}")))
                .hasMessage("The JSON has more than 1000 nested levels");
            }
            catch (Throwable t)
            {
                failure.set(t);
            }
        }, "small-stack", 256 << 10);
        thread.start();
        thread.join();
        assertThat(failure.get()).isNull();

        int levels = 0;
        for (Filter filter = parsed.get(); filter.kind() != Filter.Kind.CONDITION; levels++)
        {
            List<Filter> members = ((Filter.Group) filter).members();
            assertThat(filter.kind()).isEqualTo(levels % 2 == 0 ? Filter.Kind.AND : Filter.Kind.OR);
            assertThat(members).hasSize(2);
            filter = members.get(1);
        }
        assertThat(levels).isEqualTo(81);
    }

    @Test
    public void testErrorsDoNotQuoteTheValues()
    {
        for (String filter : List.of("{\"a\": {\"$gt\": [\"secret\"]}}", "{\"a\": {\"$date\": \"secret\"}}",
                                     "{\"a\": {\"$in\": \"secret\"}}", "{\"a\": {\"$size\": \"secret\"}}"))
            assertThatThrownBy(() -> filter(filter)).isInstanceOf(InvalidExpressionException.class)
                                                    .hasMessageNotContaining("secret")
                                                    .hasNoCause();
        assertInvalid("{\"a\\n\\u202e\": 1}", "Unknown key, at path 'a\\u000a\\u202e'");
        assertInvalid("{\"" + Strings.repeat("x", 201) + "\": 1}",
                      "Unknown key, at path '" + Strings.repeat("x", 200) + "...'");
    }

    @Test
    public void testConditionIsImmutable() throws Exception
    {
        Filter.Condition condition = condition("{\"a\": {\"$in\": [1, 2]}}");
        assertThatThrownBy(() -> condition.literals().remove(0)).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> condition.segments().add("x")).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> condition.size(0)).isInstanceOf(IllegalStateException.class);
        Filter.Group group = (Filter.Group) filter("{\"a\": 1, \"b\": 1}");
        assertThatThrownBy(() -> group.members().clear()).isInstanceOf(UnsupportedOperationException.class);
        assertThat(condition("{\"a\": {\"$exists\": true}}").literals()).isEmpty();
        assertThat(condition("{\"a\": {\"$date\": 5}}").literals().get(0).kind()).isEqualTo(JsonValue.Kind.DATE);
    }

    @Test
    public void testToString() throws Exception
    {
        assertThat(filter("{\"a.b\": \"secret\", \"$or\": [{\"c\": {\"$in\": [5]}}, {\"d\\n\": {\"$exists\": true}}]}"))
        .hasToString("AND['a.b' EQ, OR['c' IN, 'd\\u000a' EXISTS]]");
        assertThat(filter("{}")).hasToString("EVERY_DOCUMENT");
        assertThat(filter("{\"$or\": []}")).hasToString("NOTHING");
    }

    private static String nested(String start, int levels, String inner, String end)
    {
        return Strings.repeat(start, levels) + inner + Strings.repeat(end, levels);
    }

    private static void assertNegation(String filter, String negation) throws InvalidExpressionException
    {
        assertFilter(filter, filter);
        assertFilter("{\"$not\": " + filter + '}', negation);
        assertFilter("{\"$not\": " + negation + '}', filter);
        assertFilter("{\"$not\": {\"$not\": " + filter + "}}", filter);
    }

    private static void assertFilter(String filter, String expected) throws InvalidExpressionException
    {
        assertThat(FilterPrinter.print(filter(filter))).as(filter).isEqualTo(expected);
    }

    private static void assertInvalidFilter(String filter, String message)
    {
        assertInvalidStatement(filter, message);
    }

    private static void assertInvalidStatement(String filter, String message)
    {
        assertInvalid("{\"filter\": " + filter + '}', message);
    }

    private static void assertInvalid(String expression, String message)
    {
        assertThatThrownBy(() -> parse(expression)).as(expression)
                                                   .isInstanceOf(InvalidExpressionException.class)
                                                   .hasMessage(message);
    }

    private static void assertAccepted(String filter, FilterLimits limits) throws InvalidExpressionException
    {
        parse("{\"filter\": " + filter + '}', limits);
    }

    private static void assertRejected(String filter, FilterLimits limits, String message)
    {
        assertThatThrownBy(() -> parse("{\"filter\": " + filter + '}', limits))
        .isInstanceOf(InvalidExpressionException.class)
        .hasMessage(message);
    }

    private static Filter.Condition condition(String filter) throws InvalidExpressionException
    {
        return (Filter.Condition) filter(filter);
    }

    private static Filter filter(String filter) throws InvalidExpressionException
    {
        return parse("{\"filter\": " + filter + '}').filter();
    }

    private static QueryExpression parse(String expression) throws InvalidExpressionException
    {
        return parse(expression, FilterLimits.DEFAULT);
    }

    private static QueryExpression parse(String expression, FilterLimits limits) throws InvalidExpressionException
    {
        return QueryExpressionParser.parseStatement(utf8(expression), MAX_NUMBER_LENGTH, Texts.NO_PATHS, limits);
    }

    private static QueryExpression parse(ByteBuffer expression) throws InvalidExpressionException
    {
        return QueryExpressionParser.parseStatement(expression, MAX_NUMBER_LENGTH, Texts.NO_PATHS);
    }

    private static ByteBuffer utf8(String text)
    {
        return ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8));
    }
}
