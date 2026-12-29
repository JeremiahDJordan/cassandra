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
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicReference;

import com.google.common.base.Strings;
import org.junit.Test;

import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.BooleanValue;
import org.apache.cassandra.index.json.model.JsonValue.DateValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectIdValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.model.JsonValue.UuidValue;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.ObjectSizes;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class DocumentParserTest
{
    private static final int MAX_NUMBER_LENGTH = 30;
    private static final String UUID = "0123ABCD-4567-89ab-CDEF-0123456789ab";
    private static final String OBJECT_ID = "0123456789abcdefABCDEF01";

    @Test
    public void testTree() throws Exception
    {
        ObjectValue root = root(" {\"b\": [1, \"x\", null, {}]," +
                                " \"a\": {\"c\": true, \"d\": false}, \"n\": -1.50E+2}\r\n\t");
        assertThat(names(root)).containsExactly("b", "a", "n");

        ArrayValue array = (ArrayValue) root.get("b");
        assertThat(array.size()).isEqualTo(4);
        assertThat(array.element(0).kind()).isEqualTo(Kind.NUMBER);
        assertThat(array.element(1).kind()).isEqualTo(Kind.STRING);
        assertThat(array.element(2).kind()).isEqualTo(Kind.NULL);
        assertThat(array.element(3).kind()).isEqualTo(Kind.OBJECT);
        assertThat(array.element(3).size()).isEqualTo(0);

        ObjectValue inner = (ObjectValue) root.get("a");
        assertThat(((BooleanValue) inner.get("c")).value()).isTrue();
        assertThat(((BooleanValue) inner.get("d")).value()).isFalse();

        NumberValue number = (NumberValue) root.get("n");
        assertThat(number.text()).isEqualTo("-1.50E+2");
        assertThat(number.canonical()).isEqualTo(-150L);
    }

    @Test
    public void testNotJson()
    {
        for (String text : List.of("", " ", "{", "{\"a\":1", "{\"a\":[1}", "{\"a\":1,}", "{\"a\":[1,]}", "{\"a\":[,1]}",
                                   "{a:1}", "{'a':1}", "{\"a\":'x'}", "{\"a\" 1}",
                                   "{\"a\":1}//c", "{/*c*/}", "{#c\n}",
                                   "{\"a\":NaN}", "{\"a\":Infinity}", "{\"a\":-Infinity}", "{\"a\":-INF}",
                                   "{\"a\":undefined}", "{\"a\":True}",
                                   "{\"a\":01}", "{\"a\":-01}", "{\"a\":+1}", "{\"a\":.5}", "{\"a\":1.}", "{\"a\":1e}",
                                   "{\"a\":0x1}", "{\"a\":-}", "{\"a\":1x}",
                                   "{\"a\":\"\t\"}", "{\"a\n\":1}", "{\"a\":\"\u0000\"}", "{\u0000}", "\u0000{}",
                                   "{\"a\":\"\\x\"}", "{\"a\":\"\\'\"}", "{\"a\":\"\\u12\"}",
                                   "\u001e{}", "{\u000b}", "{\u00a0}", "\u2028{}"))
            assertInvalid(text);
    }

    @Test
    public void testTextAfterTheRoot() throws Exception
    {
        root("{} \n");
        for (String text : List.of("{}{}", "{} x", "{},", "{}]", "{}}", "{} 1", "{}\u0000", "{}\ufeff"))
            assertInvalid(text);
    }

    @Test
    public void testRootMustBeAnObject()
    {
        assertThatThrownBy(() -> root(" ")).hasMessage("The text is empty");
        assertThatThrownBy(() -> root("[]")).hasMessage("The root of the JSON is not an object");
        for (String text : List.of("[]", "[{}]", "1", "\"a\"", "null", "true"))
            assertInvalid(text);
    }

    @Test
    public void testByteOrderMarkAndOtherEncodings()
    {
        assertInvalid("\ufeff{}");
        assertInvalid(new byte[]{ 0x00, 0x7B, 0x00, 0x7D });
        assertInvalid("{}".getBytes(StandardCharsets.UTF_16LE));
        assertInvalid("{}".getBytes(StandardCharsets.UTF_16));
    }

    @Test
    public void testMalformedUtf8()
    {
        assertInvalid(new byte[]{ '{', '"', (byte) 0xff, '"', ':', '1', '}' });
        assertInvalid(new byte[]{ '{', '"', 'a', '"', ':', '"', (byte) 0xc3, '"', '}' });
        // U+D800 in three bytes: the type text accepts it
        assertInvalid(new byte[]{ '{', '"', 'a', '"', ':', '"', (byte) 0xed, (byte) 0xa0, (byte) 0x80, '"', '}' });
    }

    @Test
    public void testBufferIsNotConsumed() throws Exception
    {
        ByteBuffer bytes = ByteBuffer.wrap("xx{\"\u20ac\":\"\ud83d\ude00\"}y".getBytes(StandardCharsets.UTF_8));
        bytes.position(2).limit(bytes.limit() - 1);
        ByteBuffer direct = ByteBuffer.allocateDirect(bytes.remaining()).put(bytes.duplicate());
        direct.flip();
        for (ByteBuffer buffer : List.of(bytes, bytes.asReadOnlyBuffer(), direct))
        {
            int remaining = buffer.remaining();
            ObjectValue root = parse(buffer, DocumentParser.UNLIMITED_VALUES).root();
            assertThat(text(root.get("\u20ac"))).isEqualTo("\ud83d\ude00");
            assertThat(buffer.remaining()).isEqualTo(remaining);
        }
    }

    @Test
    public void testNesting() throws Exception
    {
        // the root is one level
        root(nested(998));
        root(nested(999));
        assertThatThrownBy(() -> root(nested(1000))).isInstanceOf(InvalidJsonException.class)
                                                    .hasMessageContaining("1000 nested levels");
        assertInvalid(nested(100_000));
    }

    /**
     * The threads of a node have small stacks.
     */
    @Test
    public void testDeepestDocumentOnASmallStack() throws Exception
    {
        String text = nested(999);
        DocumentLimits limits = DocumentLimits.INDEX;
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread thread = new Thread(null, () -> {
            try
            {
                for (String nested : List.of(text, nested(99)))
                    DocumentWalk.walk(utf8(nested), limits, new RecordingVisitor());
                DocumentValidator.validate(utf8(nested(99)), limits);
            }
            catch (Throwable t)
            {
                failure.set(t);
            }
        }, "small-stack", 256 << 10);
        thread.start();
        thread.join();
        assertThat(failure.get()).isNull();
    }

    @Test
    public void testLengthsAreNotLimited() throws Exception
    {
        // the defaults of Jackson are 1,000 for numbers and 50,000 for names
        String digits = Strings.repeat("9", 5_000);
        String name = Strings.repeat("n", 60_000);
        NumberValue number = (NumberValue) root("{\"" + name + "\":" + digits + '}').get(name);
        assertThat(number.text()).isEqualTo(digits);
        assertThat(number.canonical()).isNull();
    }

    @Test
    public void testLengthOfNumbers() throws Exception
    {
        for (String prefix : List.of("0.", "-0.", "-1.0e"))
        {
            assertThat(canonical(prefix + Strings.repeat("0", MAX_NUMBER_LENGTH - prefix.length() - 1))).isNotNull();
            assertThat(canonical(prefix + Strings.repeat("0", MAX_NUMBER_LENGTH - prefix.length()))).isNotNull();
            assertThat(canonical(prefix + Strings.repeat("0", MAX_NUMBER_LENGTH - prefix.length() + 1))).isNull();
        }
    }

    @Test
    public void testEscapes() throws Exception
    {
        ObjectValue root = root("{\"\\u0061\\u0000\":\"\\\"\\\\\\/\\b\\f\\n\\r\\t\\u20ac\\u0000\\ud83d\\ude00\"}");
        assertThat(text(root.get("a\u0000"))).isEqualTo("\"\\/\b\f\n\r\t\u20ac\u0000\ud83d\ude00");
    }

    @Test
    public void testLoneSurrogateInAName()
    {
        for (String name : List.of("\\ud800", "a\\udc00", "\\udc00\\ud800", "\\ud800x"))
            assertInvalid("{\"" + name + "\":1}");
        assertInvalid("{\"a\":[{\"\\ud800\":1}]}");
    }

    @Test
    public void testLoneSurrogateInAString() throws Exception
    {
        assertLoneSurrogate("\\ud800", "\ufffd");
        assertLoneSurrogate("\\udc00x", "\ufffdx");
        assertLoneSurrogate("x\\ud800\\ud800\\udc00", "x\ufffd\ud800\udc00");
        assertLoneSurrogate("\\udc00\\ud800", "\ufffd\ufffd");
        assertThat(parse("{\"a\":\"\\ud800\\udc00\\ufffd\"}").loneSurrogate()).isNull();
    }

    @Test
    public void testPathOfTheFirstLoneSurrogate() throws Exception
    {
        assertThat(parse("{\"a.b\":[0,{\"c\":\"\\ud800\"}],\"d\":\"\\ud800\"}").loneSurrogate()).isEqualTo("a&.b.1.c");
    }

    @Test
    public void testLastDuplicateWinsAtItsPosition() throws Exception
    {
        ParsedDocument document = parse("{\"a\":1,\"b\":2,\"a\":3,\"c\":4}");
        assertThat(names(document.root())).containsExactly("b", "a", "c");
        assertThat(((NumberValue) document.root().get("a")).text()).isEqualTo("3");
        assertThat(document.duplicateMember()).isEqualTo("a");
        assertThat(parse("{\"a\":{\"a\":1},\"b\":[{\"a\":1},{\"a\":1}]}").duplicateMember()).isNull();
        assertThat(parse("{\"x\":[1,{\"a\":1,\"\\u0061\":null}]}").duplicateMember()).isEqualTo("x.1.a");
    }

    @Test
    public void testNamesAreNotNormalized() throws Exception
    {
        ParsedDocument document = parse("{\"\u00e9\":1,\"e\u0301\":2}");
        assertThat(document.root().size()).isEqualTo(2);
        assertThat(document.duplicateMember()).isNull();
    }

    @Test
    public void testObjectsOfEverySize() throws Exception
    {
        for (int size = 0; size <= 2 * ObjectValue.MAX_SCANNED_MEMBERS; size++)
        {
            StringBuilder text = new StringBuilder("{");
            List<String> expected = new ArrayList<>();
            for (int i = 0; i < size; i++)
            {
                expected.add("m" + i);
                text.append(i == 0 ? "" : ",").append("\"m").append(i).append("\":").append(i);
            }
            ObjectValue root = root(text + "}");
            assertThat(names(root)).isEqualTo(expected);
            for (int i = 0; i < size; i++)
                assertThat(((NumberValue) root.value(i)).canonical()).isEqualTo((long) i);
            assertThat(root.get("none")).isNull();
        }
    }

    @Test
    public void testTextOfNumbers() throws Exception
    {
        for (String number : List.of("0", "-0", "7", "10", "-10", "1.0", "1e2", "0.5", "9223372036854775807",
                                     "-9223372036854775808", "9223372036854775808", "-9223372036854775809", "999999999999999999", "1e400"))
            assertThat(((NumberValue) member(number)).text()).isEqualTo(number);
    }

    @Test
    public void testTopLevelIdIsCheckedButNotKept() throws Exception
    {
        ParsedDocument document = parse(utf8("{\"a\":{\"_id\":1},\"_id\":{\"x\":[1,{\"y\":2}]},\"b\":2}"), 8);
        assertThat(names(document.root())).containsExactly("a", "b");
        assertThat(names((ObjectValue) document.root().get("a"))).containsExactly("_id");
        assertThat(document.duplicateMember()).isNull();

        assertThat(parse(utf8("{\"_id\":[0,{\"a\":1,\"a\":{}}]}"), 9).duplicateMember()).isEqualTo("_id.1.a");
        assertThat(parse(utf8("{\"_id\":1,\"_id\":[]}"), 9).duplicateMember()).isEqualTo("_id");
        assertThat(parse(utf8("{\"_id\":[[0],\"\\ud800\"]}"), 9).loneSurrogate()).isEqualTo("_id.1");
        assertInvalid("{\"_id\":[1,]}");
        // a key of an expression like any other
        assertThat(names(root("{\"_id\":1}"))).containsExactly("_id");
    }

    @Test
    public void testMaxParsedValues() throws Exception
    {
        // three values each: a container, a duplicate and the member of an extended value are counted
        for (String text : List.of("{\"a\":1,\"b\":[null]}", "{\"a\":1,\"a\":2,\"a\":3}", "{\"_id\":{\"a\":[0]}}",
                                   "{\"$vector\":[1,2]}", "{\"a\":{\"$date\":5},\"b\":\"\"}"))
        {
            parse(utf8(text), 4);
            parse(utf8(text), 3);
            assertThatThrownBy(() -> parse(utf8(text), 2)).isInstanceOf(TooManyValuesException.class)
                                                          .hasMessage("The document has more than 2 values");
        }
        // the parser stops there
        assertThatThrownBy(() -> parse(utf8("{\"a\":[1,2,3 not JSON"), 3)).isInstanceOf(TooManyValuesException.class);
    }

    @Test
    public void testIdHasNoSize() throws Exception
    {
        ParsedDocument document = parse(utf8("{\"_id\":[" + Strings.repeat("[0],", 1000) + "0]}"),
                                        DocumentParser.UNLIMITED_VALUES);
        assertThat(ObjectSizes.measureDeep(document)).isLessThan(200);
    }

    @Test
    public void testBinaryIsWhatTheDecoderAccepts() throws Exception
    {
        String characters = "AZaz09+/==-_ ";
        int accepted = 0;
        for (int seed = 0; seed < 20_000; seed++)
        {
            Random random = new Random(seed);
            StringBuilder text = new StringBuilder();
            for (int length = random.nextInt(10); length > 0; length--)
                text.append(characters.charAt(random.nextInt(length > 2 ? 8 : characters.length())));
            boolean expected = true;
            try
            {
                Base64.getDecoder().decode(text.toString());
                accepted++;
            }
            catch (IllegalArgumentException e)
            {
                expected = false;
            }
            assertThat(member("{\"$binary\":\"" + text + "\"}").kind()).as("seed %s: %s", seed, text)
                                                                       .isEqualTo(expected ? Kind.BINARY : Kind.OBJECT);
        }
        assertThat(accepted).isBetween(2_000, 18_000);
    }

    @Test
    public void testDuplicateMemberOfAnExtendedValue() throws Exception
    {
        ParsedDocument document = parse("{\"a\":{\"$date\":\"x\",\"$date\":2}}");
        assertThat(document.duplicateMember()).isEqualTo("a.$date");
        assertThat(((DateValue) document.root().get("a")).millis()).isEqualTo(2);
    }

    @Test
    public void testDate() throws Exception
    {
        assertThat(((DateValue) member("{\"$date\":5}")).millis()).isEqualTo(5);
        assertThat(((DateValue) member("{\"$date\":5.0}")).millis()).isEqualTo(5);
        assertThat(((DateValue) member("{\"$date\":-1}")).millis()).isEqualTo(-1);
        assertThat(((DateValue) member("{\"$date\":9223372036854775807}")).millis()).isEqualTo(Long.MAX_VALUE);
        for (String value : List.of("9223372036854775808", "5.5", "1e400", "\"5\"", "null", "[5]", "{\"$date\":5}",
                                    Strings.repeat("1", MAX_NUMBER_LENGTH + 1)))
            assertThat(member("{\"$date\":" + value + '}').kind()).as(value).isEqualTo(Kind.OBJECT);
    }

    @Test
    public void testUuid() throws Exception
    {
        UuidValue value = (UuidValue) member("{\"$uuid\":\"" + UUID + "\"}");
        assertThat(value.kind()).isEqualTo(Kind.UUID);
        assertThat(value.uuid().toString()).isEqualTo("0123abcd-4567-89ab-cdef-0123456789ab");
        for (String text : List.of("", UUID.substring(1), UUID + '0', UUID + '-', UUID.replace("-", ""),
                                   UUID.replace('A', 'g'), "0123ABCD4-567-89ab-CDEF-0123456789ab",
                                   UUID.replace('-', '_'), UUID.replace('1', '\u0661'), '{' + UUID + '}'))
            assertThat(member("{\"$uuid\":\"" + text + "\"}").kind()).as(text).isEqualTo(Kind.OBJECT);
        assertThat(member("{\"$uuid\":5}").kind()).isEqualTo(Kind.OBJECT);
    }

    @Test
    public void testObjectId() throws Exception
    {
        ObjectIdValue value = (ObjectIdValue) member("{\"$objectId\":\"" + OBJECT_ID + "\"}");
        assertThat(value.kind()).isEqualTo(Kind.OBJECT_ID);
        assertThat(Hex.bytesToHex(value.bytes())).isEqualTo("0123456789abcdefabcdef01");
        for (String text : List.of("", OBJECT_ID.substring(1), OBJECT_ID + '0', OBJECT_ID.replace('a', 'x')))
            assertThat(member("{\"$objectId\":\"" + text + "\"}").kind()).as(text).isEqualTo(Kind.OBJECT);
    }

    @Test
    public void testBinary() throws Exception
    {
        for (String text : List.of("", "QQ==", "QQ", "QUI=", "QUI", "QUJD", "+/+/", "QR=="))
        {
            TextValue value = (TextValue) member("{\"$binary\":\"" + text + "\"}");
            assertThat(value.kind()).as(text).isEqualTo(Kind.BINARY);
            assertThat(value.text()).isEqualTo(text);
        }
        for (String text : List.of("Q", "QQ=", "QUJD=", "-_-_", "QUJD\\nQUJD", "QU JD", "\u20acQQ=", "===="))
            assertThat(member("{\"$binary\":\"" + text + "\"}").kind()).as(text).isEqualTo(Kind.OBJECT);
        assertThat(member("{\"$binary\":[]}").kind()).isEqualTo(Kind.OBJECT);
    }

    @Test
    public void testExtendedValueHasOneMember() throws Exception
    {
        assertThat(member("{\"$date\":5,\"a\":1}").kind()).isEqualTo(Kind.OBJECT);
        assertThat(member("{\"$Date\":5}").kind()).isEqualTo(Kind.OBJECT);
        assertThat(member("{\"date\":5}").kind()).isEqualTo(Kind.OBJECT);
        assertThat(((ArrayValue) member("[{\"$date\":5}]")).element(0).kind()).isEqualTo(Kind.DATE);
    }

    @Test
    public void testRootIsNeverAnExtendedValue() throws Exception
    {
        assertThat(root("{\"$date\":5}").get("$date").kind()).isEqualTo(Kind.NUMBER);
        assertThat(root("{\"$binary\":\"QQ==\"}").get("$binary").kind()).isEqualTo(Kind.STRING);
    }

    @Test
    public void testErrorsDoNotQuoteTheText()
    {
        for (String text : List.of("{\"a\":secret}", "{\"a\":\"secret", "{\"secret\":\"\\q\"}", "{\"a\":1} secret"))
            assertThatThrownBy(() -> root(text)).isInstanceOf(InvalidJsonException.class)
                                                .hasMessageContaining("line 1, column")
                                                .hasMessageNotContaining("secret")
                                                .hasNoCause();
    }

    /** The root, with the given number of arrays inside. */
    private static String nested(int arrays)
    {
        return "{\"a\":" + Strings.repeat("[", arrays) + Strings.repeat("]", arrays) + '}';
    }

    private static ParsedDocument parse(String text) throws InvalidJsonException
    {
        return DocumentParser.parseExpression(utf8(text), MAX_NUMBER_LENGTH);
    }

    private static ParsedDocument parse(ByteBuffer utf8, int maxParsedValues) throws InvalidJsonException
    {
        return DocumentParser.parse(utf8, MAX_NUMBER_LENGTH, maxParsedValues);
    }

    private static ByteBuffer utf8(String text)
    {
        return ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8));
    }

    private static List<String> names(ObjectValue object)
    {
        List<String> names = new ArrayList<>();
        for (int i = 0; i < object.size(); i++)
        {
            names.add(object.name(i));
            assertThat(object.get(object.name(i))).isSameAs(object.value(i));
        }
        return names;
    }

    private static ObjectValue root(String text) throws InvalidJsonException
    {
        return parse(text).root();
    }

    private static JsonValue member(String value) throws InvalidJsonException
    {
        return root("{\"m\":" + value + '}').get("m");
    }

    private static Number canonical(String number) throws InvalidJsonException
    {
        return ((NumberValue) member(number)).canonical();
    }

    private static String text(JsonValue value)
    {
        return ((TextValue) value).text();
    }

    private static void assertLoneSurrogate(String string, String expected) throws InvalidJsonException
    {
        ParsedDocument document = parse("{\"a\":\"" + string + "\"}");
        assertThat(text(document.root().get("a"))).isEqualTo(expected);
        assertThat(document.loneSurrogate()).isEqualTo("a");
    }

    private static void assertInvalid(String text)
    {
        assertThatThrownBy(() -> root(text)).as(text).isInstanceOf(InvalidJsonException.class);
        assertInvalid(text.getBytes(StandardCharsets.UTF_8));
    }

    private static void assertInvalid(byte[] utf8)
    {
        assertThatThrownBy(() -> parse(ByteBuffer.wrap(utf8), DocumentParser.UNLIMITED_VALUES))
        .isInstanceOf(InvalidJsonException.class);
    }
}
