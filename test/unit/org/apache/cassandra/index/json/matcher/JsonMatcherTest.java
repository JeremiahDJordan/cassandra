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

package org.apache.cassandra.index.json.matcher;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.junit.Test;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.query.IdConditions;
import org.apache.cassandra.index.json.query.IdType;
import org.apache.cassandra.index.json.query.QueryExpression;
import org.apache.cassandra.index.json.query.QueryExpressionParser;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.index.json.text.TextPaths.Definition;
import org.apache.cassandra.index.json.text.Texts;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class JsonMatcherTest
{
    private static final ByteBuffer KEY = Int32Type.instance.decompose(1);
    private static final String ID = "5b6962dd-3f90-4c93-8f61-eabfa4a803e2";
    private static final String UUID_LITERAL = "{\"$uuid\":\"" + ID + "\"}";
    private static final String ID_STRING = '"' + ID + '"';
    private static final String OBJECT_ID = "{\"$objectId\":\"0123456789abcdef01234567\"}";

    /** A value of each kind; the containers start at {@link #FIRST_CONTAINER}. */
    private static final String[] KINDS = { "null", "true", "7", ID_STRING, "{\"$date\":7}", UUID_LITERAL,
                                            OBJECT_ID, "{\"$binary\":\"QQ==\"}", "[7]",
                                            "{\"x\":7}", "[]", "{}", "1e400" };
    private static final int BINARY = 7;
    private static final int FIRST_CONTAINER = 8;
    private static final int UNREPRESENTABLE = 12;

    @Test
    public void testEqualityOfEveryKind() throws Exception
    {
        for (int i = 0; i < KINDS.length; i++)
        {
            if (i == BINARY || i == UNREPRESENTABLE)
                continue;
            String literal = KINDS[i];
            boolean isContainer = i >= FIRST_CONTAINER;
            for (int j = 0; j < KINDS.length; j++)
            {
                // [7] has the element 7
                boolean isElement = i == 2 && j == FIRST_CONTAINER;
                assertOperator("$eq", "$ne", literal, KINDS[j], i == j || isElement);
                assertOperator("$in", "$nin", "[\"-\"," + literal + ']', KINDS[j], i == j || isElement);
                assertOperator("$all", null, '[' + literal + ']', KINDS[j], (i == j && !isContainer) || isElement);

                String array = "[\"+\"," + KINDS[j] + ']';
                assertOperator("$eq", "$ne", literal, array, i == j && !isContainer);
                assertOperator("$in", "$nin", "[\"-\"," + literal + ']', array, i == j && !isContainer);
                assertOperator("$all", null, '[' + literal + ']', array, i == j);
                // the elements of the elements are not looked at
                String nested = "[[" + KINDS[j] + "]]";
                assertOperator("$eq", "$ne", literal, nested, false);
                assertOperator("$in", "$nin", "[\"-\"," + literal + ']', nested, false);
                assertOperator("$all", null, '[' + literal + ']', nested, literal.equals('[' + KINDS[j] + ']'));
            }
        }
    }

    /**
     * Also with the operator under a {@code $not}.
     */
    private static void assertOperator(String operator, String negation, String operand, String value, boolean expected)
    throws Exception
    {
        String document = "{\"a\":" + value + '}';
        String condition = "{\"a\":{\"" + operator + "\":" + operand + "}}";
        assertMatches(condition, document, expected);
        assertMatches("{\"$not\":" + condition + '}', document, !expected);
        if (negation != null)
            assertMatches("{\"a\":{\"" + negation + "\":" + operand + "}}", document, !expected);
    }

    @Test
    public void testMissingPath() throws Exception
    {
        for (String condition : List.of("null", "5", "{\"$in\":[null,5]}", "{\"$all\":[null]}", "{\"$gt\":4}",
                                        "{\"$gte\":4}", "{\"$lt\":4}", "{\"$lte\":4}", "{\"$size\":0}",
                                        "{\"$exists\":true}"))
            rejects("{\"a\":" + condition + '}', "{}", "{\"b\":null}");
        for (String condition : List.of("{\"$ne\":null}", "{\"$ne\":5}", "{\"$nin\":[null,5]}", "{\"$exists\":false}"))
            accepts("{\"a\":" + condition + '}', "{}", "{\"b\":null}");
        accepts("{\"$not\":{\"a\":{\"$all\":[1]}}}", "{}");
        accepts("{\"$not\":{\"a\":{\"$size\":0}}}", "{}");
        rejects("{\"$not\":{\"a\":{\"$gt\":4}}}", "{\"a\":5}");
        accepts("{\"$not\":{\"a\":{\"$gt\":4}}}", "{\"a\":3}", "{\"a\":4}", "{}", "{\"a\":\"x\"}", "{\"a\":null}", "{\"a\":[5]}");
    }

    @Test
    public void testEqualityWithContainers() throws Exception
    {
        accepts("{\"a\":{\"x\":1}}", "{\"a\":{\"x\":1.0}}", "{\"a\":{\"x\":3,\"x\":1}}");
        rejects("{\"a\":{\"x\":1}}", "{\"a\":[{\"x\":1}]}", "{\"a\":{\"x\":1,\"y\":2}}", "{\"a\":{\"y\":1}}");
        // in the order of the members, and a duplicate has the position of its last occurrence
        rejects("{\"a\":{\"x\":1,\"y\":2}}", "{\"a\":{\"y\":2,\"x\":1}}", "{\"a\":{\"x\":1,\"y\":2,\"x\":1}}");
        accepts("{\"a\":{\"x\":1,\"y\":2}}", "{\"a\":{\"x\":1,\"y\":2}}", "{\"a\":{\"y\":2,\"x\":1,\"y\":2}}");
        accepts("{\"a\":[1,[2,{\"b\":[]}],3]}", "{\"a\":[1,[2,{\"b\":[]}],3]}");
        rejects("{\"a\":[1,[2,{\"b\":[]}],3]}", "{\"a\":[1,[2,{\"b\":[]}],4]}", "{\"a\":[1,[2,{\"b\":{}}],3]}",
                "{\"a\":[1,[2,{\"b\":[]},3]]}");
        accepts("{\"a\":[]}", "{\"a\":[]}");
        rejects("{\"a\":[]}", "{\"a\":[[]]}", "{\"a\":{}}", "{}");
        rejects("{\"a\":[\"0123456789abcdef01234567\"]}", "{\"a\":[" + OBJECT_ID + "]}");
        rejects("{\"a\":{\"x\":" + OBJECT_ID + "}}", "{\"a\":{\"x\":\"0123456789abcdef01234567\"}}");
    }

    @Test
    public void testUuids() throws Exception
    {
        String upper = "{\"$uuid\":\"" + ID.toUpperCase() + "\"}";
        String uuid = "{\"a\":" + upper + "}";
        String text = "{\"a\":" + ID_STRING + "}";
        String uuids = "{\"a\":[" + upper + "]}";
        String strings = "{\"a\":[" + ID_STRING + "]}";
        String both = "{\"a\":[" + upper + "," + ID_STRING + "]}";
        accepts("{\"a\":" + UUID_LITERAL + "}", uuid, uuids, both);
        rejects("{\"a\":" + UUID_LITERAL + "}", text, strings, "{\"a\":\"" + ID.toUpperCase() + "\"}");
        accepts(text, text, strings, both);
        rejects(text, uuid, uuids);
        accepts("{\"a\":[" + UUID_LITERAL + "]}", uuids);
        rejects(strings, uuids, both);
        accepts("{\"a\":{\"$in\":[" + UUID_LITERAL + "," + ID_STRING + "]}}", uuid, text, uuids, strings, both);
        String all = "{\"a\":{\"$all\":[" + ID_STRING + "," + UUID_LITERAL + "]}}";
        accepts(all, both);
        rejects(all, uuid, text, uuids, strings, "{\"a\":[" + upper + "," + UUID_LITERAL + "]}");
        accepts("{\"a\":{\"$size\":2}}", both);
        rejects("{\"a\":{\"$size\":2}}", uuid, uuids);
        accepts("{\"a\":{\"x\":" + UUID_LITERAL + "}}", "{\"a\":{\"x\":" + upper + "}}");
        rejects("{\"a\":{\"x\":" + UUID_LITERAL + "}}", "{\"a\":{\"x\":" + ID_STRING + "}}");
    }

    @Test
    public void testAll() throws Exception
    {
        accepts("{\"a\":{\"$all\":[1,2]}}", "{\"a\":[2,3,1]}", "{\"a\":[1,1,2]}");
        rejects("{\"a\":{\"$all\":[1,2]}}", "{\"a\":[1,1]}", "{\"a\":1}", "{\"a\":[[1,2]]}", "{\"a\":[]}");
        accepts("{\"a\":{\"$all\":[1,1.0,1e0]}}", "{\"a\":1}", "{\"a\":[1]}");
        accepts("{\"a\":{\"$all\":[[1],{\"x\":2},null,\"s\"]}}", "{\"a\":[\"s\",null,{\"x\":2},[0],[1]]}");
        rejects("{\"a\":{\"$all\":[[1],{\"x\":2},null,\"s\"]}}", "{\"a\":[\"s\",null,{\"x\":2},[0]]}");
        accepts("{\"a\":{\"$all\":[[1]]}}", "{\"a\":[[1],2]}");
        rejects("{\"a\":{\"$all\":[[1]]}}", "{\"a\":[1]}");
        rejects("{\"a\":{\"$all\":[{\"x\":1}]}}", "{\"a\":{\"x\":1}}");
        accepts("{\"$not\":{\"a\":{\"$all\":[1,2]}}}", "{\"a\":[1]}", "{\"a\":1}");
    }

    @Test
    public void testSize() throws Exception
    {
        accepts("{\"a\":{\"$size\":0}}", "{\"a\":[]}");
        rejects("{\"a\":{\"$size\":0}}", "{\"a\":{}}", "{\"a\":\"\"}", "{\"a\":[1]}", "{\"a\":null}");
        rejects("{\"a\":{\"$size\":1}}", "{\"a\":{\"x\":1}}");
        accepts("{\"a\":{\"$size\":2.0}}", "{\"a\":[1,[2,3]]}");
        // 2^32 + 1 is not 1
        rejects("{\"a\":{\"$size\":4294967297}}", "{\"a\":[1]}");
        accepts("{\"$not\":{\"a\":{\"$size\":4294967297}}}", "{\"a\":[1]}");
        accepts("{\"a\":{\"$size\":{\"$gte\":1,\"$lt\":3}}}", "{\"a\":[1]}", "{\"a\":[1,[2,3]]}");
        String[] others = { "{\"a\":[]}", "{\"a\":[1,2,3]}", "{\"a\":{\"x\":1}}", "{\"a\":2}", "{}" };
        rejects("{\"a\":{\"$size\":{\"$gte\":1,\"$lt\":3}}}", others);
        accepts("{\"$not\":{\"a\":{\"$size\":{\"$gte\":1,\"$lt\":3}}}}", others);
        rejects("{\"a\":{\"$size\":{\"$gt\":4294967296}}}", "{\"a\":[1]}");
    }

    @Test
    public void testNullItself() throws Exception
    {
        accepts("{\"a\":{\"$null\":true}}", "{\"a\":null}");
        String[] others = { "{}", "{\"a\":[null]}", "{\"a\":[]}", "{\"a\":{\"x\":null}}", "{\"a\":\"\"}", "{\"a\":0}" };
        rejects("{\"a\":{\"$null\":true}}", others);
        accepts("{\"a\":{\"$null\":false}}", others);
        rejects("{\"a\":{\"$null\":false}}", "{\"a\":null}");
    }

    @Test
    public void testHasValue() throws Exception
    {
        String[] with = { "{\"a\":0}", "{\"a\":\"\"}", "{\"a\":false}", "{\"a\":[null,1]}", "{\"a\":{\"x\":[{},{\"y\":\"\"}]}}" };
        String[] without = { "{}", "{\"a\":null}", "{\"a\":[]}", "{\"a\":{}}", "{\"a\":[null,[]]}", "{\"a\":{\"x\":[{},{\"y\":null}]}}" };
        accepts("{\"a\":{\"$hasValue\":true}}", with);
        rejects("{\"a\":{\"$hasValue\":true}}", without);
        accepts("{\"$not\":{\"a\":{\"$hasValue\":true}}}", without);
        rejects("{\"$not\":{\"a\":{\"$hasValue\":true}}}", with);
    }

    @Test
    public void testEqualityOfAnElement() throws Exception
    {
        accepts("{\"a\":{\"$elemMatch\":{\"$eq\":3}}}", "{\"a\":[1,3.0]}");
        rejects("{\"a\":{\"$elemMatch\":{\"$eq\":3}}}", "{\"a\":3}", "{\"a\":[[3]]}", "{\"a\":[\"3\"]}", "{\"a\":[]}", "{}");
        accepts("{\"a\":{\"$elemMatch\":{\"$in\":[null,{\"x\":1}]}}}", "{\"a\":[null]}", "{\"a\":[2,{\"x\":1}]}");
        String[] others = { "{\"a\":null}", "{\"a\":{\"x\":1}}", "{\"a\":[{\"x\":2}]}", "{\"a\":[1]}" };
        rejects("{\"a\":{\"$elemMatch\":{\"$in\":[null,{\"x\":1}]}}}", others);
        accepts("{\"$not\":{\"a\":{\"$elemMatch\":{\"$in\":[null,{\"x\":1}]}}}}", others);
    }

    @Test
    public void testRangeOfAnElement() throws Exception
    {
        String[] others = { "{\"a\":[0,9]}", "{\"a\":3}", "{\"a\":[[3]]}", "{\"a\":{\"x\":3}}", "{\"a\":[null]}", "{\"a\":[\"3\"]}", "{\"a\":[1,5]}", "{\"a\":[]}", "{}" };
        accepts("{\"a\":{\"$elemMatch\":{\"$gt\":1,\"$lt\":5}}}", "{\"a\":[0,3]}", "{\"a\":[\"x\",4.9,9]}");
        rejects("{\"a\":{\"$elemMatch\":{\"$gt\":1,\"$lt\":5}}}", others);
        rejects("{\"$not\":{\"a\":{\"$elemMatch\":{\"$gt\":1,\"$lt\":5}}}}", "{\"a\":[0,3]}", "{\"a\":[\"x\",4.9,9]}");
        accepts("{\"$not\":{\"a\":{\"$elemMatch\":{\"$gt\":1,\"$lt\":5}}}}", others);
        rejects("{\"a\":{\"$elemMatch\":{\"$gte\":\"0\"}}}", "{\"a\":[" + UUID_LITERAL + "," + OBJECT_ID + "]}");
        String uuids = "{\"a\":{\"$elemMatch\":{\"$gte\":" + UUID_LITERAL + ",\"$lt\":{\"$uuid\":\"81234567-89ab-cdef-0123-456789abcdef\"}}}}";
        accepts(uuids, "{\"a\":[1," + UUID_LITERAL + "]}");
        rejects(uuids, "{\"a\":[" + ID_STRING + "]}", "{\"a\":" + UUID_LITERAL + "}", "{\"a\":[{\"$uuid\":\"01234567-89ab-4def-0123-456789abcdef\"}]}");
    }

    /**
     * Two conditions in the filter are about the same element, and with names in it only elements that are objects are asked.
     */
    @Test
    public void testFilterForAnElement() throws Exception
    {
        String both = "{\"a\":{\"$elemMatch\":{\"x\":1,\"y\":{\"$gt\":2}}}}";
        String[] with = { "{\"a\":[{\"x\":2,\"y\":3},{\"x\":1,\"y\":3}]}", "{\"a\":[7,{\"x\":[1],\"y\":3}]}" };
        String[] without = { "{\"a\":[{\"x\":1,\"y\":2},{\"x\":2,\"y\":3}]}", "{\"a\":{\"x\":1,\"y\":3}}", "{\"a\":[[{\"x\":1,\"y\":3}]]}", "{\"a\":[]}", "{}" };
        accepts(both, with);
        rejects(both, without);
        accepts("{\"$not\":" + both + '}', without);
        rejects("{\"$not\":" + both + '}', with);
        for (String lacks : List.of("{\"x\":{\"$exists\":false}}", "{\"$not\":{\"x\":1}}", "{\"$or\":[{\"x\":{\"$ne\":1}},{\"y\":1}]}"))
        {
            accepts("{\"a\":{\"$elemMatch\":" + lacks + "}}", "{\"a\":[{}]}", "{\"a\":[{\"x\":1},{\"z\":1}]}");
            rejects("{\"a\":{\"$elemMatch\":" + lacks + "}}", "{\"a\":[7]}", "{\"a\":[[]]}", "{\"a\":[null,{\"x\":1}]}", "{\"a\":{}}", "{}");
        }
        accepts("{\"a\":{\"$elemMatch\":{\"b.&0\":1,\"c\":{\"$elemMatch\":{\"x\":1}}}}}", "{\"a\":[{\"b\":[1]},{\"b\":[1],\"c\":[{\"x\":1}]}]}");
        rejects("{\"a\":{\"$elemMatch\":{\"b.&0\":1,\"c\":{\"$elemMatch\":{\"x\":1}}}}}", "{\"a\":[{\"b\":[1]},{\"b\":[2,1],\"c\":[{\"x\":1}]}]}");
        // a position asks only arrays
        accepts("{\"a\":{\"$elemMatch\":{\"&1\":{\"$exists\":false}}}}", "{\"a\":[[1]]}");
        rejects("{\"a\":{\"$elemMatch\":{\"&1\":{\"$exists\":false}}}}", "{\"a\":[{},1,[1,2]]}");
    }

    /**
     * The mark after a step stands for an object, or for each object of an array.
     */
    @Test
    public void testEachObject() throws Exception
    {
        String[] with = { "{\"a\":{\"x\":1}}", "{\"a\":[7,{\"x\":2},{\"x\":1}]}", "{\"a\":[{\"x\":[3,1]}]}" };
        String[] without = { "{\"a\":{\"x\":2}}", "{\"a\":[{\"x\":2}]}", "{\"a\":[[{\"x\":1}]]}", "{\"a\":1}", "{\"a\":[]}", "{}" };
        accepts("{\"a.&+.x\":1}", with);
        rejects("{\"a.&+.x\":1}", without);
        accepts("{\"a.&+.x\":{\"$ne\":1}}", without);
        rejects("{\"a.&+.x\":{\"$ne\":1}}", with);
        accepts("{\"a.&+.b.&+.x\":{\"$gt\":3}}", "{\"a\":[{\"b\":{\"x\":1}},{\"b\":[{\"x\":3},{\"x\":4}]}]}", "{\"a\":{\"b\":{\"x\":4}}}");
        accepts("{\"a.&+.x\":{\"$exists\":false}}", "{\"a\":[{},{\"y\":1}]}", "{\"a\":{}}", "{}");

        String same = "{\"a.&+\":{\"$elemMatch\":{\"x\":1,\"y\":{\"$ne\":2}}}}";
        accepts(same, "{\"a\":{\"x\":1}}", "{\"a\":[{\"x\":1,\"y\":2},{\"x\":1,\"y\":3}]}");
        rejects(same, "{\"a\":{\"x\":1,\"y\":2}}", "{\"a\":[{\"x\":1,\"y\":2},{\"y\":3}]}", "{\"a\":7}", "{}");
        accepts("{\"a.&+\":{\"$elemMatch\":{\"x\":{\"$exists\":false}}}}", "{\"a\":{}}", "{\"a\":[{\"x\":1},{}]}");
        rejects("{\"a.&+\":{\"$elemMatch\":{\"x\":{\"$exists\":false}}}}", "{\"a\":{\"x\":1}}", "{\"a\":[7]}", "{\"a\":7}", "{}");
    }

    /**
     * The empty path is the element itself, and isn't looked into if it is an array.
     */
    @Test
    public void testElementItself() throws Exception
    {
        accepts("{\"a\":{\"$elemMatch\":{\"\":5}}}", "{\"a\":[1,5.0]}");
        rejects("{\"a\":{\"$elemMatch\":{\"\":5}}}", "{\"a\":[[5]]}", "{\"a\":5}", "{\"a\":[{\"\":5}]}");
        accepts("{\"a\":{\"$elemMatch\":{\"\":{\"$like\":\"x%\"}}}}", "{\"a\":[1,\"xy\"]}");
        rejects("{\"a\":{\"$elemMatch\":{\"\":{\"$like\":\"x%\"}}}}", "{\"a\":[[\"xy\"]]}", "{\"a\":\"xy\"}");
        accepts("{\"a\":{\"$elemMatch\":{\"\":{\"$ne\":5}}}}", "{\"a\":[5,null]}", "{\"a\":[[5]]}");
        rejects("{\"a\":{\"$elemMatch\":{\"\":{\"$ne\":5}}}}", "{\"a\":[5,5]}", "{\"a\":[]}", "{\"a\":6}");
        accepts("{\"a\":{\"$elemMatch\":{\"$or\":[{\"\":{\"$lt\":2}},{\"\":{\"$gt\":8}}]}}}", "{\"a\":[5,9]}");
        rejects("{\"a\":{\"$elemMatch\":{\"$or\":[{\"\":{\"$lt\":2}},{\"\":{\"$gt\":8}}]}}}", "{\"a\":[5,8]}");
        accepts("{\"a\":{\"$elemMatch\":{\"\":{\"$elemMatch\":{\"$eq\":5}}}}}", "{\"a\":[[1],[5]]}");
        rejects("{\"a\":{\"$elemMatch\":{\"\":{\"$elemMatch\":{\"$eq\":5}}}}}", "{\"a\":[5]}");
    }

    @Test
    public void testLike() throws Exception
    {
        String product = "{\"sku\":\"MX-4410-B\",\"t\":[\"ab\",\"cd\"],\"n\":4410}";
        String[] others = { "{\"sku\":null}", "{}", "{\"sku\":\"\"}", "{\"sku\":4410}", "{\"sku\":{\"x\":\"4410\"}}", "{\"sku\":[[\"4410\"]]}" };
        accepts("{\"sku\":{\"$like\":\"%4410%\"}}", product, "{\"sku\":\"mx_4410\"}", "{\"sku\":[1,\"x4410\"]}");
        rejects("{\"sku\":{\"$like\":\"%4410%\"}}", others);
        accepts("{\"$not\":{\"sku\":{\"$like\":\"%4410%\"}}}", others);
        rejects("{\"$not\":{\"sku\":{\"$like\":\"%4410%\"}}}", product);
        accepts("{\"t\":{\"$like\":\"c%\"}}", product);
        rejects("{\"t\":{\"$like\":\"%b%c%\"}}", product);
        rejects("{\"n\":{\"$like\":\"44%\"}}", product);
        accepts("{\"sku\":{\"$like\":\"mx!_%\",\"$escape\":\"!\"}}", "{\"sku\":\"mx_4410\"}");
        rejects("{\"sku\":{\"$like\":\"mx!_%\",\"$escape\":\"!\"}}", "{\"sku\":\"mxy\"}");
        accepts("{\"sku\":{\"$like\":\"__x\"}}", "{\"sku\":\"\u00e9\ud834\udd1ex\"}");
        rejects("{\"sku\":{\"$like\":\"___x\"}}", "{\"sku\":\"\u00e9\ud834\udd1ex\"}");
        String prefix = "{\"sku\":{\"$like\":\"" + ID.substring(0, 8) + "%\"}}";
        accepts(prefix, "{\"sku\":" + ID_STRING + "}");
        rejects(prefix, "{\"sku\":" + UUID_LITERAL + "}", "{\"sku\":[" + UUID_LITERAL + "]}");
        rejects("{\"sku\":{\"$like\":\"01234567%\"}}", "{\"sku\":" + OBJECT_ID + "}", "{\"sku\":[" + OBJECT_ID + "]}");
    }

    @Test
    public void testRegexp() throws Exception
    {
        accepts("{\"sku\":{\"$regexp\":\"MX-[0-9]{4}(-B)?\"}}", "{\"sku\":\"MX-4410-B\"}", "{\"sku\":\"MX-4410\"}", "{\"sku\":[1,\"MX-1234\"]}");
        // the whole string has to match, with the same letters
        rejects("{\"sku\":{\"$regexp\":\"MX-[0-9]{4}(-B)?\"}}", "{\"sku\":\"MX-44100\"}", "{\"sku\":\"mx-4410\"}", "{\"sku\":[[\"MX-4410\"]]}", "{\"sku\":null}", "{}");
        rejects("{\"n\":{\"$regexp\":\"[0-9]+\"}}", "{\"n\":4410}");
        // the empty string is a value
        String[] strings = { "{\"sku\":\"\"}", "{\"sku\":\"x\\ny\"}", "{\"sku\":[\"\"]}" };
        String[] others = { "{\"sku\":5}", "{\"sku\":null}", "{\"sku\":[]}", "{}", "{\"sku\":" + UUID_LITERAL + "}" };
        accepts("{\"sku\":{\"$regexp\":\".*\"}}", strings);
        rejects("{\"sku\":{\"$regexp\":\".*\"}}", others);
        accepts("{\"$not\":{\"sku\":{\"$regexp\":\".*\"}}}", others);
        rejects("{\"$not\":{\"sku\":{\"$regexp\":\".*\"}}}", strings);
    }

    @Test
    public void testFuzzy() throws Exception
    {
        String fuzzy = "{\"a\":{\"$fuzzy\":" + ID_STRING + "}}";
        accepts(fuzzy, "{\"a\":" + ID_STRING + "}");
        rejects(fuzzy, "{\"a\":" + UUID_LITERAL + "}", "{\"a\":[" + UUID_LITERAL + "]}");
        accepts("{\"a\":{\"$fuzzy\":\"Sollara\"}}", "{\"a\":\"Solara\"}", "{\"a\":\"Sollara\"}", "{\"a\":[1,\"Sollaar\"]}");
        rejects("{\"a\":{\"$fuzzy\":\"Sollara\"}}", "{\"a\":\"solara\"}", "{\"a\":\"Solar\u015f shoes\"}", "{\"a\":null}", "{}", "{\"a\":[[\"Solara\"]]}");
        rejects("{\"a\":{\"$fuzzy\":\"MX\"}}", "{\"a\":\"MY\"}");
        accepts("{\"a\":{\"$fuzzy\":\"MXY\"}}", "{\"a\":\"MYX\"}");
        accepts("{\"a\":{\"$fuzzy\":{\"value\":\"MX\",\"exactEdits\":true}}}", "{\"a\":\"MY\"}");
        rejects("{\"$not\":{\"a\":{\"$fuzzy\":\"MXY\"}}}", "{\"a\":\"MYX\"}");
        accepts("{\"$not\":{\"a\":{\"$fuzzy\":\"MXY\"}}}", "{\"a\":\"MZZ\"}", "{\"a\":7}", "{}");
    }

    @Test
    public void testGeoWithin() throws Exception
    {
        String box = "{\"a\":{\"$geoWithin\":{\"box\":{\"southwest\":{\"lat\":0,\"lon\":0},\"northeast\":{\"lat\":10,\"lon\":20}}}}}";
        String inside = "{\"lat\":5,\"lon\":15}";
        accepts(box, "{\"a\":" + inside + "}", "{\"a\":{\"lat\":5,\"lon\":15,\"accuracy\":5}}",
                "{\"a\":{\"type\":\"Point\",\"coordinates\":[15,5]}}", "{\"a\":{\"type\":\"Point\",\"coordinates\":[15,5,100]}}",
                // on the edge, and another type than the one of GeoJSON
                "{\"a\":{\"lat\":10,\"lon\":20}}", "{\"a\":{\"lat\":0,\"lon\":0.0}}", "{\"a\":{\"type\":\"shop\",\"lat\":5,\"lon\":15}}",
                "{\"a\":[1,{\"lat\":50,\"lon\":15}," + inside + "]}", "{\"a\":[{\"type\":\"Point\",\"coordinates\":[15,5]}]}");
        rejects(box, "{}", "{\"a\":null}", "{\"a\":\"5,15\"}", "{\"a\":5}", "{\"a\":[]}", "{\"a\":[15,5]}", "{\"a\":[[" + inside + "]]}", "{\"a\":{\"b\":" + inside + "}}",
                "{\"a\":{\"lat\":15,\"lon\":5}}", "{\"a\":{\"lat\":10.000000000000002,\"lon\":15}}", "{\"a\":{\"lat\":5}}", "{\"a\":{\"lat\":\"5\",\"lon\":15}}",
                "{\"a\":{\"lat\":5,\"lng\":15}}", "{\"a\":{\"lat\":null,\"lon\":15}}",
                // read as GeoJSON only, longitude first
                "{\"a\":{\"type\":\"Point\",\"lat\":5,\"lon\":15}}", "{\"a\":{\"type\":\"Point\",\"coordinates\":[5,15]}}", "{\"a\":{\"type\":\"Point\",\"coordinates\":[5]}}",
                "{\"a\":{\"type\":\"LineString\",\"coordinates\":[[15,5],[16,5]]}}");
        // two points can meet one condition each
        accepts("{\"$and\":[" + box + "," + box.replace("\"lat\":0,", "\"lat\":-10,").replace("\"lat\":10,", "\"lat\":-5,") + "]}",
                "{\"a\":[" + inside + ",{\"lat\":-7,\"lon\":15}]}");

        String world = "{\"a\":{\"$geoWithin\":{\"circle\":{\"center\":{\"lat\":0,\"lon\":0},\"radius\":1e9}}}}";
        accepts(world, "{\"a\":{\"lat\":90,\"lon\":180}}", "{\"a\":{\"lat\":-90,\"lon\":-180}}");
        rejects(world, "{\"a\":{\"lat\":95,\"lon\":15}}", "{\"a\":{\"lat\":5,\"lon\":181}}", "{\"a\":{\"lat\":5,\"lon\":1e999}}");
        accepts("{\"a\":{\"$geoWithin\":{\"circle\":{\"center\":{\"lat\":5,\"lon\":15},\"radius\":0}}}}", "{\"a\":" + inside + "}");

        String acrossDateLine = "{\"a\":{\"$geoWithin\":{\"box\":{\"southwest\":{\"lat\":0,\"lon\":170},\"northeast\":{\"lat\":10,\"lon\":-170}}}}}";
        accepts(acrossDateLine, "{\"a\":{\"lat\":5,\"lon\":175}}", "{\"a\":{\"lat\":5,\"lon\":-175}}", "{\"a\":{\"lat\":5,\"lon\":180}}");
        rejects(acrossDateLine, "{\"a\":" + inside + "}");

        String polygon = "{\"a\":{\"$geoWithin\":{\"polygon\":{\"type\":\"Polygon\",\"coordinates\":[[[0,0],[20,0],[20,10],[0,10],[0,0]],[[5,2],[5,8],[10,8],[10,2],[5,2]]]}}}}";
        accepts(polygon, "{\"a\":" + inside + "}", "{\"a\":{\"lat\":2,\"lon\":7}}", "{\"a\":{\"lat\":0,\"lon\":7}}");
        rejects(polygon, "{\"a\":{\"lat\":5,\"lon\":7}}", "{\"a\":{\"lat\":11,\"lon\":7}}");
    }

    /**
     * Each list is in order.
     */
    @Test
    public void testRanges() throws Exception
    {
        List<List<String>> types = List.of(
            List.of("-1e308", "-9223372036854775808", "-1.5", "0", "5e-324", "9007199254740992", "9007199254740993",
                    "9223372036854775807", "9223372036854775808", "1e308"),
            // by UTF-8 bytes, not by char
            List.of("\"\"", "\"\\u0000\"", "\"a\"", "\"a\\u0000\"", "\"aa\"", "\"b\"", "\"\u20ac\"", "\"\ue000\"",
                    "\"\uffee\"", "\"\ud83d\ude00\"", "\"\ud83d\ude01\""),
            List.of("{\"$uuid\":\"f0554d6e-29bb-11e5-b345-feff819cdc9f\"}",
                    "{\"$uuid\":\"00554d6e-29bc-11e5-b345-feff819cdc9f\"}",
                    "{\"$uuid\":\"01234567-89ab-cdef-0123-456789abcdef\"}",
                    "{\"$uuid\":\"01234567-89ab-cdef-8123-456789abcdef\"}",
                    "{\"$uuid\":\"81234567-89ab-cdef-0123-456789abcdef\"}",
                    "{\"$uuid\":\"81234567-89ab-cdef-8123-456789abcdef\"}"),
            List.of(OBJECT_ID, "{\"$objectId\":\"8123456789ABCDEF01234567\"}"),
            List.of("false", "true"),
            List.of("{\"$date\":-9223372036854775808}", "{\"$date\":-1}", "{\"$date\":0}",
                    "{\"$date\":9223372036854775807}"));
        for (List<String> type : types)
        {
            for (int bound = 0; bound < type.size(); bound++)
            {
                for (int value = 0; value < type.size(); value++)
                    assertRanges(type.get(bound), type.get(value), Integer.compare(value, bound));
                // the elements of an array are not looked at
                for (String other : List.of("null", '[' + type.get(bound) + ']', "{}", "1e400", "{\"$binary\":\"\"}"))
                    assertOutOfRanges(type.get(bound), other);
                for (List<String> otherType : types)
                {
                    if (otherType != type)
                        assertOutOfRanges(type.get(bound), otherType.get(0));
                }
            }
        }
        assertOutOfRanges(UUID_LITERAL, "\"z\"");
        assertOutOfRanges(UUID_LITERAL, ID_STRING);
        assertOutOfRanges(ID_STRING, UUID_LITERAL);
        assertRanges(UUID_LITERAL, "{\"$uuid\":\"" + ID.toUpperCase() + "\"}", 0);
    }

    private static void assertRanges(String bound, String value, int order) throws Exception
    {
        String document = "{\"a\":" + value + '}';
        assertMatches("{\"a\":{\"$gt\":" + bound + "}}", document, order > 0);
        assertMatches("{\"a\":{\"$gte\":" + bound + "}}", document, order >= 0);
        assertMatches("{\"a\":{\"$lt\":" + bound + "}}", document, order < 0);
        assertMatches("{\"a\":{\"$lte\":" + bound + "}}", document, order <= 0);
    }

    private static void assertOutOfRanges(String bound, String value) throws Exception
    {
        for (String range : List.of("$gt", "$gte", "$lt", "$lte"))
        {
            rejects("{\"a\":{\"" + range + "\":" + bound + "}}", "{\"a\":" + value + '}');
            accepts("{\"$not\":{\"a\":{\"" + range + "\":" + bound + "}}}", "{\"a\":" + value + '}');
        }
    }

    @Test
    public void testNumbers() throws Exception
    {
        accepts("{\"a\":5}", "{\"a\":5}", "{\"a\":5.0}", "{\"a\":0.5e1}", "{\"a\":[1,5]}");
        rejects("{\"a\":5}", "{\"a\":\"5\"}", "{\"a\":[[5]]}", "{\"a\":{\"$date\":5}}");
        accepts("{\"a\":0}", "{\"a\":-0.0}");
        accepts("{\"a\":0.1}", "{\"a\":0.10000000000000000001}");
        rejects("{\"a\":9007199254740993}", "{\"a\":9007199254740992}");
    }

    @Test
    public void testPaths() throws Exception
    {
        accepts("{\"a.b\":1}", "{\"a\":{\"b\":1}}");
        rejects("{\"a.b\":1}", "{\"a.b\":1}", "{\"a\":[{\"b\":1}]}", "{\"a\":\"b\"}", "{\"a\":null}");
        accepts("{\"a&.b\":1}", "{\"a.b\":1}");
        accepts("{\"a&&\":1}", "{\"a&\":1}");
        accepts("{\"a.1.b\":1}", "{\"a\":[0,{\"b\":1}]}", "{\"a\":{\"1\":{\"b\":1}}}");
        rejects("{\"a.1\":1}", "{\"a\":[1]}", "{\"a\":{\"01\":1}}");
        // not the canonical form of a position
        rejects("{\"a.01\":1}", "{\"a\":[0,1]}");
        accepts("{\"a.01\":1}", "{\"a\":{\"01\":1}}");
        rejects("{\"a.4294967296\":1}", "{\"a\":[1]}");
        accepts("{\".x\":1}", "{\"\":{\"x\":1}}");
        accepts("{\"a.\":1}", "{\"a\":{\"\":1}}");
        accepts("{\"a._id\":1}", "{\"a\":{\"_id\":1}}");
        // an extended value is a scalar, and no part of the text is a path
        rejects("{\"a.x\":{\"$exists\":true}}", "{\"a\":{\"$date\":1}}", "{\"a\":\"{\\\"x\\\":1}\"}");
        accepts("{\"$vector\":{\"$exists\":true}}", "{\"$vector\":[1,2]}", "{\"$vector\":null}");
        rejects("{\"$vector\":{\"$exists\":true}}", "{\"a\":{\"$vector\":[1]}}");
        // more members than those that are searched one by one
        accepts("{\"k9\":9}", "{\"k0\":0,\"k1\":1,\"k2\":2,\"k3\":3,\"k4\":4,\"k5\":5,\"k6\":6,\"k7\":7,\"k9\":9}");
    }

    @Test
    public void testGroups() throws Exception
    {
        accepts("{\"a\":1,\"b\":2}", "{\"a\":1,\"b\":2}");
        rejects("{\"a\":1,\"b\":2}", "{\"a\":1}", "{\"b\":2}");
        accepts("{\"$or\":[{\"a\":1},{\"b\":2}]}", "{\"a\":1}", "{\"b\":2}");
        rejects("{\"$or\":[{\"a\":1},{\"b\":2}]}", "{\"a\":2,\"b\":1}");
        accepts("{\"$not\":{\"a\":1,\"b\":2}}", "{\"a\":1}", "{\"b\":2}", "{}");
        rejects("{\"$not\":{\"a\":1,\"b\":2}}", "{\"a\":1,\"b\":2}");
        rejects("{\"a\":{\"$gt\":1,\"$lt\":3}}", "{\"a\":1}", "{\"a\":3}");
        accepts("{\"a\":{\"$gt\":1,\"$lt\":3}}", "{\"a\":2}");
        accepts("{}", "{}", "{\"a\":1}");
        rejects("{\"$or\":[]}", "{}", "{\"a\":1}");
    }

    /**
     * Whatever the filter says, and also when only the key is in it.
     */
    @Test
    public void testDocumentThatIsNotValid() throws Exception
    {
        List<String> filters = List.of("{}", "{\"a\":{\"$ne\":1}}", "{\"a\":{\"$exists\":false}}", "{\"_id\":1}",
                                       "{\"_id\":{\"$ne\":2}}", "{\"_id\":{\"$gte\":1}}",
                                       "{\"$or\":[{\"_id\":1},{\"a\":1}]}", "{\"$or\":[{\"a\":1},{\"_id\":1}]}",
                                       "{\"$or\":[{\"_id\":2},{\"a\":{\"$ne\":1}}]}",
                                       "{\"$or\":[{\"a\":{\"$ne\":1}},{\"b\":{\"$ne\":1}}]}");
        List<ByteBuffer> invalid = new ArrayList<>();
        for (String text : List.of("", " ", "null", "1", "[{\"a\":1}]", "\"a\"", "{", "{\"a\":1}}", "{\"a\":1}{}",
                                   "{\"a\":01}", "{a:1}", "{\"\\ud800\":1}", "{\"a\":NaN}", "\ufeff{}"))
            invalid.add(Matchers.utf8(text));
        invalid.add(Matchers.utf8("{\"a\":" + "[".repeat(1_000) + "]".repeat(1_000) + '}'));
        invalid.add(ByteBuffer.wrap(new byte[]{ '{', '"', 'a', '"', ':', '"', (byte) 0xC0, (byte) 0x80, '"', '}' }));
        for (String filter : filters)
        {
            for (JsonMatcher matcher : matchers(filter, Int32Type.instance))
            {
                assertThat(matcher.matches(KEY, Matchers.utf8("{}"))).as(filter).isTrue();
                assertThat(matcher.matches(KEY, null)).as(filter).isFalse();
                for (ByteBuffer document : invalid)
                    assertThat(matcher.matches(KEY, document)).as(filter).isFalse();
            }
        }
    }

    @Test
    public void testDocumentThatBypassedValidation() throws Exception
    {
        accepts("{\"a\":\"x\ufffdy\"}", "{\"a\":\"x\\ud800y\"}");
        accepts("{\"a\":2}", "{\"a\":1,\"a\":2}");
        rejects("{\"a\":1}", "{\"a\":1,\"a\":2}");
        accepts("{\"a\":{\"$date\":2}}", "{\"a\":{\"$date\":\"x\",\"$date\":2}}");

        // neither the infinity nor the largest number, also when it is an element
        String unrepresentable = "{\"a\":1e400,\"b\":[1e400],\"c\":1" + "0".repeat(100) + '}';
        accepts("{\"a\":{\"$exists\":true},\"b\":{\"$size\":1},\"c\":{\"$ne\":1e100}}", unrepresentable);
        accepts("{\"a\":{\"$ne\":5,\"$nin\":[5,null]},\"$not\":{\"a\":{\"$all\":[5]}}}", unrepresentable);
        rejects("{\"b\":{\"$in\":[1e308,null]}}", unrepresentable);
        rejects("{\"b\":[1e308]}", unrepresentable);

        // an extended value that is not valid is an object
        String invalidDate = "{\"a\":{\"$date\":{\"x\":[1.5]}}}";
        accepts("{\"a\":{\"$exists\":true,\"$ne\":{\"$date\":1}}}", invalidDate);
        rejects("{\"a\":{\"$gt\":{\"$date\":1}}}", invalidDate);
        accepts("{\"a.b\":1}", "{\"a\":{\"$x\":0,\"b\":1}}");
        // the root is not an extended value
        accepts("{\"a\":{\"$exists\":false}}", "{\"$date\":5}");

        // deeper, longer and larger than the limits of the index
        accepts("{\"" + "a.".repeat(500) + "b\":1}", "{\"a\":".repeat(500) + "{\"b\":1}" + "}".repeat(500));
        accepts("{\"a.150000\":1}", "{\"a\":[" + "0,".repeat(150_000) + "1]}");
    }

    @Test
    public void testKeys() throws Exception
    {
        AbstractType<Integer> type = Int32Type.instance;
        assertKeys(type, "{\"_id\":1}", List.of(1), List.of(-1, 0, 2));
        assertKeys(type, "{\"_id\":{\"$ne\":1}}", List.of(0, 2), List.of(1));
        assertKeys(type, "{\"_id\":{\"$in\":[1,3]}}", List.of(1, 3), List.of(2));
        assertKeys(type, "{\"_id\":{\"$nin\":[1,3]}}", List.of(2), List.of(1, 3));
        assertKeys(type, "{\"_id\":{\"$gt\":1}}", List.of(2), List.of(-1, 1));
        assertKeys(type, "{\"_id\":{\"$gte\":1}}", List.of(1, 2), List.of(0));
        assertKeys(type, "{\"_id\":{\"$lt\":1}}", List.of(-1, 0), List.of(1, 2));
        assertKeys(type, "{\"_id\":{\"$lte\":1}}", List.of(-1, 1), List.of(2));
        assertKeys(type, "{\"$not\":{\"_id\":{\"$gt\":1}}}", List.of(0, 1), List.of(2));
        assertKeys(type, "{\"_id\":{\"$gt\":1,\"$lt\":3}}", List.of(2), List.of(1, 3));
        // a member of the document is not the key
        assertKeys(type, "{\"$or\":[{\"_id\":1},{\"a\":5}]}", List.of(1), List.of(5));

        assertKeys(UTF8Type.instance, "{\"_id\":{\"$gt\":\"\uffee\"}}", List.of("\ud83d\ude00"), List.of("", "a"));
        // equal to no key, and below every key
        assertKeys(UTF8Type.instance, "{\"_id\":\"\"}", List.of(), List.of("a"));
        assertKeys(UTF8Type.instance, "{\"_id\":{\"$ne\":\"\",\"$gt\":\"\"}}", List.of("a"), List.of());
        assertKeys(BooleanType.instance, "{\"_id\":{\"$lt\":true}}", List.of(false), List.of(true));
        assertKeys(TimestampType.instance, "{\"_id\":{\"$gte\":{\"$date\":5}}}", List.of(new Date(5), new Date(6)),
                   List.of(new Date(4)));
        assertKeys(UUIDType.instance, "{\"_id\":\"" + ID.toUpperCase() + "\"}", List.of(UUID.fromString(ID)),
                   List.of(new UUID(0, 0)));
    }

    /**
     * Equality is that of the bytes; a range uses the numbers.
     */
    @Test
    public void testKeysThatAreNumbers() throws Exception
    {
        DoubleType doubles = DoubleType.instance;
        assertKeys(doubles, "{\"_id\":0}", List.of(0.0), List.of(-0.0));
        assertKeys(doubles, "{\"_id\":{\"$gte\":0,\"$lte\":0}}", List.of(0.0, -0.0), List.of());
        List<Double> notFinite = List.of(Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY);
        for (String range : List.of("$gt", "$gte", "$lt", "$lte"))
            assertKeys(doubles, "{\"_id\":{\"" + range + "\":0}}", List.of(), notFinite);
        assertKeys(doubles, "{\"_id\":{\"$ne\":0}}", notFinite, List.of());

        DecimalType decimals = DecimalType.instance;
        assertKeys(decimals, "{\"_id\":1.10}", List.of(new BigDecimal("1.10")), List.of(new BigDecimal("1.1")));
        assertKeys(decimals, "{\"_id\":{\"$gte\":1.10}}",
                   List.of(new BigDecimal("1.1"), new BigDecimal("1e300")),
                   List.of(new BigDecimal("1e400"), new BigDecimal(BigInteger.TEN.pow(200))));
    }

    @SafeVarargs
    private static <T> void assertKeys(AbstractType<T> type, String filter, List<? extends T>... keys) throws Exception
    {
        for (JsonMatcher matcher : matchers(filter, type))
        {
            for (int i = 0; i < 2; i++)
            {
                for (T key : keys[i])
                {
                    boolean matches = matcher.matches(type.decompose(key), Matchers.utf8("{\"_id\":5}"));
                    assertThat(matches).as("%s on %s", filter, key).isEqualTo(i == 0);
                }
            }
        }
    }

    /**
     * Also from memory outside the heap, and with a filter that does not build the tree.
     */
    @Test
    public void testBuffersAreNotMoved() throws Exception
    {
        for (String filter : List.of("{\"$or\":[{\"_id\":{\"$gt\":7}},{\"_id\":7},{\"a\":1}]}", "{\"_id\":1}"))
        {
            JsonMatcher matcher = Matchers.onCoordinator(filter, Int32Type.instance);
            for (int kind = 0; kind < 4; kind++)
            {
                ByteBuffer key = Matchers.buffer(new byte[]{ 0, 0, 0, 1 }, kind);
                ByteBuffer document = Matchers.buffer("{\"a\":1}".getBytes(StandardCharsets.UTF_8), kind);
                int keyPosition = key.position();
                int documentPosition = document.position();
                for (int i = 0; i < 2; i++)
                    assertThat(matcher.matches(key, document)).as("%s, kind %d", filter, kind).isTrue();
                assertThat(key.position()).isEqualTo(keyPosition);
                assertThat(key.remaining()).isEqualTo(4);
                assertThat(document.position()).isEqualTo(documentPosition);
                assertThat(document.remaining()).isEqualTo(7);
            }
        }

        // text _id range with heap, direct and read-only buffers
        JsonMatcher textRange = Matchers.onCoordinator("{\"_id\":{\"$gt\":\"b\",\"$lt\":\"d\"}}", UTF8Type.instance);
        for (int kind = 0; kind < 4; kind++)
        {
            ByteBuffer document = Matchers.buffer("{}".getBytes(StandardCharsets.UTF_8), kind);
            assertThat(textRange.matches(Matchers.buffer("c".getBytes(StandardCharsets.UTF_8), kind), document))
            .as("kind %d", kind).isTrue();
            assertThat(textRange.matches(Matchers.buffer("a".getBytes(StandardCharsets.UTF_8), kind), document))
            .as("kind %d", kind).isFalse();
        }
        ByteBuffer readOnlyHeap = ByteBuffer.wrap("c".getBytes(StandardCharsets.UTF_8)).asReadOnlyBuffer();
        assertThat(textRange.matches(readOnlyHeap, Matchers.utf8("{}"))).isTrue();
        assertThat(readOnlyHeap.position()).isZero();
    }

    @Test
    public void testPartitionKeyOfSeveralColumns() throws Exception
    {
        ByteBuffer key = ByteBuffer.wrap(new byte[]{ 1, 2, 3 });
        for (JsonMatcher matcher : matchers("{\"a\":1}", null))
        {
            assertThat(matcher.matches(key, Matchers.utf8("{\"a\":1}"))).isTrue();
            assertThat(matcher.matches(key, Matchers.utf8("{\"a\":2}"))).isFalse();
        }
    }

    @Test
    public void testNumberLengthsMustAgree() throws Exception
    {
        QueryExpression expression = parse("{\"filter\":{\"_id\":1}}");
        IdType otherLength = new IdType(Int32Type.instance, Matchers.MAX_NUMBER_LENGTH + 1);
        assertThatThrownBy(() -> new IdConditions(expression, otherLength))
        .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * The key of the type of the partition key accepts, but no literal can name.
     */
    @Test
    public void testKeysThatNoLiteralNames() throws Exception
    {
        // an encoded surrogate: a string, ordered by its bytes
        ByteBuffer surrogate = ByteBuffer.wrap(new byte[]{ (byte) 0xED, (byte) 0xA0, (byte) 0x80 });
        UTF8Type.instance.validate(surrogate);
        assertKey(UTF8Type.instance, surrogate, List.of("{\"_id\":{\"$gt\":\"\ud7ff\"}}",
                                                        "{\"_id\":{\"$lt\":\"\ue000\"}}",
                                                        "{\"_id\":{\"$ne\":\"\ud7ff\"}}",
                                                        "{\"$not\":{\"_id\":{\"$gt\":\"\ue000\"}}}"),
                  List.of("{\"_id\":{\"$lt\":\"\ud7ff\"}}", "{\"_id\":{\"$gt\":\"\ue000\"}}",
                          "{\"$not\":{\"_id\":{\"$lt\":\"\ue000\"}}}", "{\"_id\":\"\ufffd\"}"));

        // a scale without digits: an unrepresentable number
        ByteBuffer noDigits = ByteBuffer.wrap(new byte[]{ 0, 0, 0, 1 });
        DecimalType.instance.validate(noDigits);
        assertKey(DecimalType.instance, noDigits, List.of("{\"_id\":{\"$ne\":0}}", "{\"_id\":{\"$nin\":[0,1]}}",
                                                          "{\"$not\":{\"_id\":{\"$gt\":0}}}", "{\"$not\":{\"_id\":{\"$lte\":0}}}"),
                  List.of("{\"_id\":{\"$gt\":0}}", "{\"_id\":{\"$lt\":0}}", "{\"_id\":0}"));
    }

    private static void assertKey(AbstractType<?> type, ByteBuffer key, List<String> accepting, List<String> rejecting)
    throws Exception
    {
        for (int i = 0; i < 2; i++)
        {
            for (String filter : i == 0 ? accepting : rejecting)
            {
                for (JsonMatcher matcher : matchers(filter, type))
                    assertThat(matcher.matches(key, Matchers.utf8("{}"))).as(filter).isEqualTo(i == 0);
            }
        }
    }

    /**
     * The filter has the most groups inside each other, and the values as many levels as a document can have.
     */
    @Test
    public void testDeepFilterAndDocuments() throws Exception
    {
        StringBuilder filter = new StringBuilder();
        for (int i = 0; i < 16; i++)
            filter.append(i % 2 == 0 ? "{\"$or\":[{\"b\":" : "{\"$and\":[{\"c\":").append(i).append("},");
        filter.append("{\"a\":1}").append("]}".repeat(16));
        String levels = "[".repeat(DocumentParser.MAX_NESTING - 5);
        String ends = "]".repeat(DocumentParser.MAX_NESTING - 5);
        String deep = "{\"a\":" + levels + "1" + ends + '}';
        String other = "{\"a\":" + levels + "2" + ends + '}';

        Throwable[] failure = new Throwable[1];
        // a few frames for each level would not fit
        Thread thread = new Thread(null, () -> {
            try
            {
                rejects(filter.toString(), "{\"a\":1}", deep);
                accepts(deep, deep);
                rejects(deep, other);
                accepts("{\"a\":{\"$in\":[1," + levels + "2" + ends + "]}}", other);
                accepts("{\"a\":{\"$all\":[" + levels + "2" + ends + "]}}", "{\"a\":[1," + levels + "2" + ends + "]}");
            }
            catch (Throwable t)
            {
                failure[0] = t;
            }
        }, "small stack", 256 * 1024);
        thread.start();
        thread.join();
        assertThat(failure[0]).isNull();
    }

    /**
     * Without a search in the lists each filter needs a billion comparisons.
     */
    @Test(timeout = 60_000)
    public void testLongListsAndWideDocuments() throws Exception
    {
        StringBuilder scalars = new StringBuilder("[-1");
        StringBuilder arrays = new StringBuilder("[[-1]");
        for (int i = 1; i < 1_000; i++)
        {
            scalars.append(",-").append(i + 1);
            arrays.append(",[-").append(i + 1).append(']');
        }
        String wideScalars = "{\"a\":[" + "1,".repeat(1_000_000) + "-1000]}";
        String wideArrays = "{\"a\":[" + "[1],".repeat(1_000_000) + "[-1000]]}";
        accepts("{\"a\":{\"$in\":" + scalars + "]}}", wideScalars);
        rejects("{\"a\":{\"$all\":" + scalars + "]}}", wideScalars);
        rejects("{\"a\":{\"$in\":" + arrays + "]}}", wideArrays);
        rejects("{\"a\":{\"$all\":" + arrays + "]}}", wideArrays);
        String longString = "x".repeat(60_000);
        accepts("{\"a\":{\"$gt\":\"" + longString + "\"}}", "{\"a\":\"" + "x".repeat(4_000_000) + "\"}");
    }

    @Test
    public void testSharedBetweenThreads() throws Exception
    {
        String filter = "{\"$or\":[{\"_id\":{\"$lt\":100}}," +
                        "{\"a\":{\"$all\":[[1,[2]],3]}},{\"b\":{\"$in\":[5,\"x\"]}}]}";
        JsonMatcher matcher = Matchers.onCoordinator(filter, Int32Type.instance);
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try
        {
            List<Future<?>> results = new ArrayList<>();
            for (int thread = 0; thread < 4; thread++)
            {
                results.add(executor.submit(() -> {
                    for (int i = 0; i < 20_000; i++)
                    {
                        ByteBuffer document = Matchers.utf8("{\"b\":[" + i % 7 + "],\"a\":[[1,[2]]," + i % 5 + "]}");
                        boolean expected = i < 100 || i % 5 == 3 || i % 7 == 5;
                        ByteBuffer key = Int32Type.instance.decompose(i);
                        assertThat(matcher.matches(key, document)).isEqualTo(expected);
                    }
                }));
            }
            for (Future<?> result : results)
                result.get();
        }
        finally
        {
            executor.shutdownNow();
        }
    }

    /**
     * Text paths keep object elements of arrays during partial parsing, while positional and plain conditions keep their rules.
     */
    @Test
    public void testTextPathsThroughArraysOfObjects() throws Exception
    {
        TextPaths textPaths = new TextPaths(List.of(new Definition("reviews.text", "standard", null).withPositions(),
                                                    new Definition("reviews.0.text", "standard", null).withPositions(),
                                                    new Definition("orders.items.note", "standard", null).withPositions(),
                                                    new Definition("attrs.*", "standard", null).withPositions(),
                                                    new Definition("all", "standard", null, false, List.of("reviews.text", "orders.items.*")).withPositions()));
        String doc = "{\"reviews\":[{\"rating\":5,\"text\":\"nice red\",\"extra\":1},\"skip\",null,[{\"text\":\"nested\"}],{\"rating\":2,\"text\":[\"blue\",\"shoes\"]}]," +
                     "\"orders\":[{\"items\":[{\"note\":\"fast shipping\"},{\"note\":\"good box\"}]}]," +
                     "\"attrs\":[{\"0\":\"first\",\"k\":\"red\"},{\"0\":\"red shoes\",\"k\":\"blue\"}]}";
        assertTextMatches(textPaths, "{\"reviews.text\":{\"$match\":\"nice shoes\"}}", doc, true);
        assertTextMatches(textPaths, "{\"reviews.text\":{\"$match\":\"nested\"}}", doc, false);
        assertTextMatches(textPaths, "{\"reviews.text\":{\"$phrase\":\"nice red\"}}", doc, true);
        assertTextMatches(textPaths, "{\"reviews.text\":{\"$phrase\":\"red blue\"}}", doc, false);
        assertTextMatches(textPaths, "{\"reviews.0.text\":{\"$match\":\"nice\"}}", doc, true);
        assertTextMatches(textPaths, "{\"reviews.0.text\":{\"$match\":\"shoes\"}}", doc, false);
        assertTextMatches(textPaths, "{\"reviews.0.rating\":5,\"reviews.text\":{\"$match\":\"nice shoes\"}}", doc, true);
        assertTextMatches(textPaths, "{\"reviews.0.rating\":2,\"reviews.text\":{\"$match\":\"nice shoes\"}}", doc, false);
        assertTextMatches(textPaths, "{\"reviews.1.rating\":5,\"reviews.text\":{\"$match\":\"nice\"}}",
                          "{\"reviews\":[\"skip\",{\"rating\":5,\"text\":\"nice\"}]}", true);
        assertTextMatches(textPaths, "{\"reviews.1.rating\":2,\"reviews.text\":{\"$match\":\"nice\"}}",
                          "{\"reviews\":[\"skip\",{\"rating\":5,\"text\":\"nice\"}]}", false);
        assertTextMatches(textPaths, "{\"reviews.0\":{\"rating\":5,\"text\":\"nice red\",\"extra\":1},\"reviews.text\":{\"$match\":\"shoes\"}}", doc, true);
        assertTextMatches(textPaths, "{\"reviews.rating\":5,\"reviews.text\":{\"$match\":\"nice\"}}", doc, false);
        assertTextMatches(textPaths, "{\"orders.items.note\":{\"$match\":\"fast box\"}}", doc, true);
        assertTextMatches(textPaths, "{\"orders.items.note\":{\"$phrase\":\"fast shipping\"}}", doc, true);
        assertTextMatches(textPaths, "{\"orders.items.note\":{\"$phrase\":\"shipping good\"}}", doc, false);
        assertTextMatches(textPaths, "{\"attrs.k\":{\"$match\":\"red blue\"}}", doc, true);
        assertTextMatches(textPaths, "{\"attrs.0\":{\"$phrase\":\"red shoes\"}}", doc, true);
        assertTextMatches(textPaths, "{\"all\":{\"$match\":\"nice box\"}}", doc, true);
        assertTextMatches(textPaths, "{\"all\":{\"$phrase\":\"fast shipping\"}}", doc, true);
        assertTextMatches(textPaths, "{\"all\":{\"$phrase\":\"red blue\"}}", doc, false);
        // bare arrays inside arrays are skipped
        assertTextMatches(textPaths, "{\"reviews.text\":{\"$match\":\"deep\"}}", "{\"reviews\":[[{\"text\":\"deep\"}]]}", false);

        // a member named as a place, below an element that also has a text
        assertTextMatches(textPaths, "{\"reviews.text\":{\"$match\":\"blue\"},\"reviews.0.0.0.0\":\"ok\"}",
                          "{\"reviews\":[{\"text\":\"blue\",\"0\":{\"0\":{\"0\":\"ok\"}}}]}", true);
        assertTextMatches(textPaths, "{\"reviews.text\":{\"$match\":\"blue\"},\"reviews.0.0.0.0\":\"ok\"}",
                          "{\"reviews\":[{\"text\":\"blue\"}]}", false);
        String manyZeros = "reviews." + "0.".repeat(20) + "0";
        String nestedZeros = "{\"reviews\":[{\"text\":\"blue\"," + "\"0\":{".repeat(19) + "\"0\":\"ok\"" + "}".repeat(19) + "}]}";
        assertTextMatches(textPaths, "{\"reviews.text\":{\"$match\":\"blue\"},\"" + manyZeros + "\":\"ok\"}", nestedZeros, true);
        assertTextMatches(textPaths, "{\"reviews.text\":{\"$match\":\"blue\"},\"" + manyZeros + "\":\"ok\"}", "{\"reviews\":[{\"text\":\"blue\"}]}", false);

        // a place in an array in an element whose text is searched through both arrays
        TextPaths nestedPaths = Texts.paths("standard", "a.b.c");
        assertTextMatches(nestedPaths, "{\"a.0.b.0.x\":1,\"a.b.c\":{\"$match\":\"hi bye\"}}",
                          "{\"a\":[{\"b\":[{\"x\":1,\"c\":\"hi\"},{\"c\":\"bye\"}]}]}", true);
        assertTextMatches(nestedPaths, "{\"a.0.b.0.x\":2,\"a.b.c\":{\"$match\":\"hi bye\"}}",
                          "{\"a\":[{\"b\":[{\"x\":1,\"c\":\"hi\"},{\"c\":\"bye\"}]}]}", false);

        // repeated named steps through arrays of objects fit on a small stack
        int depth = 450;
        String deepPath = "a.".repeat(depth) + "text";
        TextPaths deepTextPaths = Texts.paths("standard", deepPath);
        String deep = "{\"a\":[".repeat(depth) + "{\"text\":\"deep\"}" + "]}".repeat(depth);
        Throwable[] failure = new Throwable[1];
        Thread thread = new Thread(null, () -> {
            try
            {
                assertTextMatches(deepTextPaths, "{\"" + deepPath + "\":{\"$match\":\"deep\"}}", deep, true);
                assertTextMatches(deepTextPaths, "{\"$not\":{\"" + deepPath + "\":{\"$match\":\"deep\"}}}", deep, false);
            }
            catch (Throwable t)
            {
                failure[0] = t;
            }
        }, "small stack", 256 * 1024);
        thread.start();
        thread.join();
        assertThat(failure[0]).isNull();
    }

    private static void assertTextMatches(TextPaths textPaths, String filter, String document, boolean expected) throws Exception
    {
        JsonMatcher matcher = Matchers.onCoordinator(filter, Int32Type.instance, textPaths);
        assertThat(matcher.matches(KEY, Matchers.utf8(document))).as("%s on %s", cut(filter), cut(document)).isEqualTo(expected);
    }

    private static QueryExpression parse(String text) throws Exception
    {
        return QueryExpressionParser.parseStatement(Matchers.utf8(text), Matchers.MAX_NUMBER_LENGTH, Texts.NO_PATHS);
    }

    private static List<JsonMatcher> matchers(String filter, AbstractType<?> keyType) throws Exception
    {
        return List.of(Matchers.onCoordinator(filter, keyType));
    }

    private static void accepts(String filter, String... documents) throws Exception
    {
        for (String document : documents)
            assertMatches(filter, document, true);
    }

    private static void rejects(String filter, String... documents) throws Exception
    {
        for (String document : documents)
            assertMatches(filter, document, false);
    }

    private static void assertMatches(String filter, String document, boolean expected) throws Exception
    {
        for (JsonMatcher matcher : matchers(filter, Int32Type.instance))
            assertThat(matcher.matches(KEY, Matchers.utf8(document)))
            .as("%s on %s", cut(filter), cut(document)).isEqualTo(expected);
    }

    private static String cut(String text)
    {
        return text.length() > 200 ? text.substring(0, 200) + "..." : text;
    }
}
