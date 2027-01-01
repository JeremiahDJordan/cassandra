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

package org.apache.cassandra.index.json.model;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

import com.google.common.base.Strings;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class DocumentValidatorTest
{
    static final class LimitsBuilder
    {
        private int maxDocumentBytes = DocumentLimits.write().maxDocumentBytes;
        private int maxDepth = DocumentLimits.write().maxDepth;
        private int maxMembers = DocumentLimits.write().maxMembers;
        private int maxArrayElements = DocumentLimits.write().maxArrayElements;
        private int maxPathLength = DocumentLimits.write().maxPathLength;
        private int maxNumberLength = DocumentLimits.write().maxNumberLength;
        private int maxIndexedValues = DocumentLimits.write().maxIndexedValues;
        private int maxParsedValues = DocumentLimits.write().maxParsedValues;

        LimitsBuilder maxDocumentBytes(int limit)
        {
            maxDocumentBytes = limit;
            return this;
        }

        LimitsBuilder maxDepth(int limit)
        {
            maxDepth = limit;
            return this;
        }

        LimitsBuilder maxMembers(int limit)
        {
            maxMembers = limit;
            return this;
        }

        LimitsBuilder maxArrayElements(int limit)
        {
            maxArrayElements = limit;
            return this;
        }

        LimitsBuilder maxPathLength(int limit)
        {
            maxPathLength = limit;
            return this;
        }

        LimitsBuilder maxNumberLength(int limit)
        {
            maxNumberLength = limit;
            return this;
        }

        LimitsBuilder maxIndexedValues(int limit)
        {
            maxIndexedValues = limit;
            return this;
        }

        LimitsBuilder maxParsedValues(int limit)
        {
            maxParsedValues = limit;
            return this;
        }

        DocumentLimits build()
        {
            return new DocumentLimits(maxDocumentBytes, maxDepth, maxMembers, maxArrayElements,
                                      maxPathLength, maxNumberLength, maxIndexedValues, maxParsedValues);
        }
    }

    static LimitsBuilder limits()
    {
        return new LimitsBuilder();
    }

    @Test
    public void testDefaults()
    {
        assertThat(DocumentLimits.write().maxDocumentBytes).isEqualTo(4_000_000);
        assertThat(DocumentLimits.write().maxDepth).isEqualTo(16);
        assertThat(DocumentLimits.write().maxMembers).isEqualTo(50_000);
        assertThat(DocumentLimits.write().maxArrayElements).isEqualTo(10_000);
        assertThat(DocumentLimits.write().maxPathLength).isEqualTo(1_000);
        assertThat(DocumentLimits.write().maxNumberLength).isEqualTo(100);
        assertThat(DocumentLimits.write().maxIndexedValues).isEqualTo(100_000);
        assertThat(DocumentLimits.write().maxParsedValues).isEqualTo(1_000_000);

        assertThat(DocumentLimits.INDEX.maxDocumentBytes).isEqualTo(4_000_000);
        assertThat(DocumentLimits.INDEX.maxDepth).isEqualTo(100);
        assertThat(DocumentLimits.INDEX.maxPathLength).isEqualTo(1_000);
        assertThat(DocumentLimits.INDEX.maxNumberLength).isEqualTo(100);
        assertThat(DocumentLimits.INDEX.maxParsedValues).isEqualTo(1_000_000);
    }

    @Test
    public void testMaxParsedValues() throws Exception
    {
        // what the other limits do not count
        for (String text : List.of("{\"_id\":[1,2]}", "{\"$vector\":[1,2]}", "{\"\":[1,2]}"))
        {
            accept(text, limits().maxParsedValues(4).maxIndexedValues(2).maxArrayElements(2));
            accept(text, limits().maxParsedValues(3).maxIndexedValues(2).maxArrayElements(2));
            reject(text, limits().maxParsedValues(2).maxIndexedValues(2).maxArrayElements(2),
                   "more than 2 values");
        }
    }

    @Test
    public void testTextOfTheMessages()
    {
        reject("{\"x\nERROR\":1}", "not valid JSON");
        reject("{\"x\\nERROR \u202e\":1e400}", "at path 'x\\u000aERROR \\u202e'");
        reject("{\"$x\":1}", "starts with $ at the root");
    }

    @Test
    public void testAccepted() throws Exception
    {
        accept("{}");
        accept("{\"_id\":1,\"a\":[1,{\"b\":null}],\"\":[1,2],\"c.d\":{\"$date\":5},\"e\":{\"$binary\":\"QQ==\"}," +
               "\"$vector\":[1],\"$vectorize\":\"x\",\"$lexical\":\"y\"}");
    }

    @Test
    public void testNotJson()
    {
        reject("", "The text is empty");
        reject("[]", "not an object");
        reject("{", "not valid JSON");
    }

    @Test
    public void testMaxDocumentBytes() throws Exception
    {
        // 11 bytes and 9 characters
        String text = "{\"\u20ac\":1}  ";
        accept(text, limits().maxDocumentBytes(12));
        accept(text, limits().maxDocumentBytes(11));
        reject(text, limits().maxDocumentBytes(10), "11 bytes");
        // tested before parsing
        reject("not JSON", limits().maxDocumentBytes(7), "8 bytes");
    }

    @Test
    public void testMaxDepth() throws Exception
    {
        for (String text : List.of("{\"a\":[1,{\"b\":1}]}", "{\"a\":[[]]}", "{\"a\":{\"b\":{}}}", "{\"\":[{}]}"))
        {
            accept(text, limits().maxDepth(4));
            accept(text, limits().maxDepth(3));
            reject(text, limits().maxDepth(2), "2 nested containers");
        }
        accept("{\"a\":1}", limits().maxDepth(1));
        reject("{\"\":{}}", limits().maxDepth(1), "1 nested containers");
    }

    @Test
    public void testMaxMembers() throws Exception
    {
        for (String text : List.of("{\"a\":1,\"b\":[{\"c\":1}]}", "{\"\":{\"a\":1,\"b\":1}}",
                                   "{\"a\":{\"$date\":1},\"b\":1,\"c\":1}",
                                   "{\"$vector\":{\"x\":1,\"y\":2},\"b\":1,\"c\":1}"))
        {
            accept(text, limits().maxMembers(4));
            accept(text, limits().maxMembers(3));
            reject(text, limits().maxMembers(2), "2 object members");
        }
    }

    @Test
    public void testMaxArrayElements() throws Exception
    {
        for (String text : List.of("{\"a\":[1,2,3]}", "{\"a\":[[1,2,3]]}", "{\"\":[1,2,3]}"))
        {
            accept(text, limits().maxArrayElements(4));
            accept(text, limits().maxArrayElements(3));
            reject(text, limits().maxArrayElements(2), "3 elements");
        }
    }

    @Test
    public void testMaxPathLength() throws Exception
    {
        // names and one dot between two names; neither positions nor escapes; UTF-16 units
        for (String text : List.of("{\"abc\":1}", "{\"a\":{\"b\":1}}", "{\"a\":[[{\"b\":1}]]}", "{\"a.b\":[1]}",
                                   "{\"\":{\"ab\":1}}", "{\"\ud83d\ude00&\":1}", "{\"\":{\"\":{\"\":{\"\":1}}}}"))
        {
            accept(text, limits().maxPathLength(4));
            accept(text, limits().maxPathLength(3));
            reject(text, limits().maxPathLength(2), "more than 2 characters");
        }
        // reserved fields have a path like any other member
        reject("{\"$vector\":1}", limits().maxPathLength(6), "more than 6 characters");
        accept("{\"$vector\":1}", limits().maxPathLength(7));
    }

    @Test
    public void testMaxNumberLength() throws Exception
    {
        String text = "{\"a\":[-123.0]}";
        accept(text, limits().maxNumberLength(7));
        accept(text, limits().maxNumberLength(6));
        reject(text, limits().maxNumberLength(5), "at path 'a.0'");
    }

    @Test
    public void testMaxIndexedValues() throws Exception
    {
        for (String text : List.of("{\"a\":1,\"b\":[null]}", "{\"a\":{\"b\":{},\"c\":[]}}", "{\"\":[1,2,3]}",
                                   "{\"a\":[{\"$date\":1},{\"$binary\":\"\"}]}",
                                   "{\"$vector\":[1,2],\"a\":[1]}",
                                   "{\"_id\":[1,2],\"a\":[1,2]}"))
        {
            accept(text, limits().maxIndexedValues(4));
            accept(text, limits().maxIndexedValues(3));
            reject(text, limits().maxIndexedValues(2), "2 values");
        }
    }

    @Test
    public void testMaxBytesOfPaths() throws Exception
    {
        LimitsBuilder limits = limits().maxArrayElements(20_000).maxIndexedValues(20_000);
        // the array has the path, too, and each step into one counts
        String name = "n".repeat(1000);
        accept("{\"" + name + "\":[" + "0,".repeat(9_968) + "0]}", limits);
        reject("{\"" + name + "\":[" + "0,".repeat(9_969) + "0]}", limits, "more than 10000000 bytes together");
        name = "\u4E2D".repeat(500);
        accept("{\"" + name + "\":[" + "0,".repeat(6_651) + "0]}", limits);
        reject("{\"" + name + "\":[" + "0,".repeat(6_652) + "0]}", limits, "more than 10000000 bytes together");
    }

    @Test
    public void testLimitsOfWrites()
    {
        DocumentLimits limits = DocumentLimits.ofWrites(1, 1_000_000, 500_000);
        assertThat(limits.maxParsedValues).isEqualTo(1_000_000);
        assertThat(limits.with(7, null, 8).maxMembers).isEqualTo(7);
        assertThat(limits.with(7, null, 8).maxArrayElements).isEqualTo(1_000_000);
        assertThat(limits.with(7, null, 8).maxIndexedValues).isEqualTo(8);
        // a vector has that many
        assertThat(limits.with(7, null, 8).maxParsedValues).isEqualTo(100_000);
        assertThatIllegalArgumentException().isThrownBy(() -> DocumentLimits.ofWrites(0, 1, 1));
        assertThatIllegalArgumentException().isThrownBy(() -> DocumentLimits.ofWrites(1, 1, 1_000_001));
    }

    @Test
    public void testDuplicateMembers()
    {
        reject("{\"a\":1,\"a\":1}", "Duplicate member name at path 'a'");
        reject("{\"b\":[{\"a\":1,\"a\":2}]}", "at path 'b.0.a'");
        // everywhere, unlike the other rules
        reject("{\"_id\":{\"a\":1,\"a\":2}}", "Duplicate");
        reject("{\"$vector\":{\"a\":1,\"a\":2}}", "Duplicate");
        reject("{\"_id\":1,\"_id\":1}", "Duplicate");
    }

    @Test
    public void testLoneSurrogates()
    {
        reject("{\"a\":[\"\\ud800\"]}", "lone surrogate at path 'a.0'");
        reject("{\"_id\":\"\\ud800\"}", "lone surrogate");
        reject("{\"$lexical\":\"\\ud800\"}", "lone surrogate");
        reject("{\"\\ud800\":1}", "not valid JSON");
    }

    @Test
    public void testDollarNames()
    {
        for (String name : List.of("$", "$a", "$Vector", "$date", "$uuid", "$objectId", "$binary"))
            reject("{\"" + name + "\":5}", "starts with $");
        // reserved at the top level only
        for (String name : List.of("$vector", "$vectorize", "$lexical"))
        {
            reject("{\"a\":{\"" + name + "\":5}}", "starts with $ at path 'a'");
            reject("{\"\":{\"" + name + "\":5}}", "starts with $");
        }
        reject("{\"a\":{\"$date\":5,\"b\":1}}", "starts with $");
        reject("{\"a\":{\"b\":1,\"$x\":1}}", "starts with $");
    }

    @Test
    public void testInvalidExtendedValues()
    {
        reject("{\"a\":{\"$date\":1.5}}", "whole milliseconds since 1970 as in {\"$date\": 1762768800000}, at path 'a'");
        reject("{\"a\":{\"$date\":\"2025-11-10T10:00:00Z\"}}", "whole milliseconds since 1970");
        reject("{\"a\":{\"$date\":{\"$date\":5}}}", "Invalid value for $date");
        reject("{\"a\":[{\"$uuid\":\"x\"}]}", "Invalid value for $uuid at path 'a.0'");
        reject("{\"a\":{\"$objectId\":\"x\"}}", "Invalid value for $objectId");
        reject("{\"a\":{\"$binary\":\"x\"}}", "Invalid value for $binary");
    }

    @Test
    public void testUnrepresentableNumbers()
    {
        reject("{\"a\":1e400}", "Number out of range");
        reject("{\"\":-1e400}", "Number out of range");
    }

    @Test
    public void testIdAndReservedFieldsAreNotChecked() throws Exception
    {
        String content = "{\"$x\":1e400,\"d\":{\"$date\":\"x\"},\"long name\":[[[[1,2,3]]]]}";
        LimitsBuilder limits = limits().maxDepth(1).maxArrayElements(1).maxPathLength(10)
                                       .maxIndexedValues(1).maxMembers(1);
        for (String name : List.of("_id", "$vector", "$vectorize", "$lexical"))
            accept("{\"" + name + "\":" + content + '}', limits);
        // no property and no value
        accept("{\"_id\":1,\"a\":1}", limits);
        reject("{\"$vector\":1,\"a\":1}", limits, "1 object members");
        // only at the top level
        reject("{\"a\":{\"_id\":1e400}}", "at path 'a._id'");
    }

    @Test
    public void testLongPathInTheMessage()
    {
        String name = Strings.repeat("n", 999);
        assertThatThrownBy(() -> accept("{\"" + name + "\":1e400}"))
        .hasMessageEndingWith("at path '" + name.substring(0, 200) + "...'");
    }

    private static void accept(String text) throws InvalidJsonException
    {
        accept(text, limits());
    }

    private static void accept(String text, LimitsBuilder limits) throws InvalidJsonException
    {
        DocumentValidator.validate(ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8)), limits.build());
    }

    private static void reject(String text, String message)
    {
        reject(text, limits(), message);
    }

    private static void reject(String text, LimitsBuilder limits, String message)
    {
        assertThatThrownBy(() -> accept(text, limits)).as(text)
                                                      .isInstanceOf(InvalidJsonException.class)
                                                      .hasMessageContaining(message);
    }
}
