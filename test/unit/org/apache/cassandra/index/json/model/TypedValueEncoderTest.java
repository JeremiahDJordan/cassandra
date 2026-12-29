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

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicReference;

import com.google.common.base.Strings;
import com.google.common.primitives.Bytes;
import com.google.common.primitives.Ints;
import org.junit.Test;

import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.BooleanValue;
import org.apache.cassandra.index.json.model.JsonValue.ContainerValue;
import org.apache.cassandra.index.json.model.JsonValue.DateValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectIdValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.model.JsonValue.TypedValue;
import org.apache.cassandra.utils.Hex;
import org.apache.lucene.util.NumericUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TypedValueEncoderTest
{
    private static final int MAX_NUMBER_LENGTH = 100;

    @Test
    public void testPublishedBytes()
    {
        assertContainerHash("[]", "60" + "48bfe6d7a4da65ee726ac13429cac11a");
        assertContainerHash("{}", "61" + "8de8cd75798aab2cec56bcc45f463021");
        assertContainerHash("[1]", "60" + "70903b08d343e7dc1d11eeb3fa0fe67f");
        assertContainerHash("{\"a\":\"x\"}", "61" + "fbcb1e14387813c733c15e6169d80f15");
        assertContainerHash("[1,[\"x\"],{}]", "60" + "f410c41a08677480c10808ab08c0434e");
        assertContainerHash("[1e400]", "60" + "1c8bfe03e8e787af46126e86fa356046");
        assertContainerHash("[null,true,{\"$date\":5},0.1,\"\u20ac\"]", "60" + "8f69b07698db278990746394717c929a");
        assertContainerHash("{\"a.b\":-1}", "61" + "15bb701853107e3c0a55978498c117b9");
        assertContainerHash("[{\"$binary\":\"QQ==\"}]", "60" + "187441891e2c8129b694534db1024d74");

        // 8-byte hash matches the prefix of the 16-byte hash
        ContainerValue container = container("[1,[\"x\"],{}]");
        assertHex(TypedValueEncoder.containerHash(container, 8), "60" + "f410c41a08677480");
        assertThatThrownBy(() -> TypedValueEncoder.containerHash(container, 4))
        .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testEveryKindInsideContainers()
    {
        String objectId = "{\"$objectId\":\"0123456789ABCDEF01234567\"}";
        assertSame("[" + objectId + "]", "[{\"$objectId\":\"0123456789abcdef01234567\"}]");
        assertDiffer("[" + objectId + "]", "[\"0123456789abcdef01234567\"]");
        assertDiffer("{\"x\":" + objectId + "}", "{\"x\":\"0123456789abcdef01234567\"}");
        String uuid = "{\"$uuid\":\"01234567-89ab-cdef-0123-456789abcdef\"}";
        String upper = "{\"$uuid\":\"01234567-89AB-CDEF-0123-456789ABCDEF\"}";
        String text = "\"01234567-89ab-cdef-0123-456789abcdef\"";
        assertSame("[" + uuid + "]", "[" + upper + "]");
        assertDiffer("[" + uuid + "]", "[" + text + "]");
        assertSame("{\"x\":" + uuid + "}", "{\"x\":" + upper + "}");
        assertDiffer("{\"x\":" + uuid + "}", "{\"x\":" + text + "}");
        assertDiffer("[\"01234567-89AB-CDEF-0123-456789abcdef\"]", "[\"01234567-89ab-cdef-0123-456789abcdef\"]");
        assertSame("[{\"$date\":-1.0}]", "[{\"$date\":-1}]");
        assertSame("[null,false,true,0,-0.0,1.0,9007199254740993]", "[null,false,true,0,0,1,9007199254740993]");
        assertDiffer("[9007199254740992]", "[9007199254740993]");
        assertDiffer("[9223372036854775807]", "[9223372036854775808]");
    }

    @Test
    public void testHashOfValuesWithoutTypedValue()
    {
        byte[] number = concat(hex("3f00000005"), utf8("1E400"));
        assertContainerHash("[1E400]", "60" + Hex.bytesToHex(hash(concat(hex("6000000001"), number))));
        // the same number, but another text
        assertDiffer("[1E400]", "[1e400]");
        assertDiffer("[1e400]", "[\"1e400\"]");

        byte[] binary = concat(hex("6100000001"), hex("00000007"), utf8("$binary"), hex("5000000004"), utf8("QQ=="));
        assertContainerHash("[{\"$binary\":\"QQ==\"}]",
                            "60" + Hex.bytesToHex(hash(concat(hex("6000000001"), hex("61"), hash(binary)))));
        assertDiffer("[{\"$binary\":\"QQ==\"}]", "[{\"$binary\":\"QQ\"}]");
    }

    @Test
    public void testLongStringsAreHashedInFull()
    {
        assertDiffer("[\"" + Strings.repeat("a", 1024) + "b\"]", "[\"" + Strings.repeat("a", 1024) + "c\"]");
        String wide = Strings.repeat("\ud83d\ude00", 500);
        assertThat(TypedValueEncoder.containerHash(container("[\"" + wide + "\"]")))
        .isEqualTo(reference(value("[\"" + wide + "\"]"), false));
    }

    @Test
    public void testDifferentContainers()
    {
        List<String> texts = List.of("[]", "{}", "[[]]", "[{}]", "[null]", "[null,null]", "[[],[]]", "[[[]]]",
                                     "[false]", "[0]", "[\"\"]", "[\"0\"]", "[1,2]", "[2,1]", "[[1,2]]", "[[1],2]",
                                     "[1,[2]]",
                                     "[\"a\",\"b\"]", "[\"ab\"]", "[\"a\",\"b\",\"\"]", "[1]", "[{\"$date\":1}]",
                                     "[1.5]",
                                     "{\"a\":null}", "{\"\":null}", "{\"a\":1,\"b\":2}", "{\"b\":2,\"a\":1}",
                                     "{\"a\":\"b\"}", "{\"ab\":\"\"}", "{\"\":\"ab\"}", "{\"a.b\":1}", "{\"a&.b\":1}",
                                     "{\"a\":{\"b\":1}}", "{\"a\":[1]}", "{\"a\":1}");
        Map<String, String> textOf = new HashMap<>();
        for (String text : texts)
            assertThat(textOf.put(Hex.bytesToHex(TypedValueEncoder.containerHash(container(text))), text)).as(text).isNull();

        assertSame("[1, 1.0, 1e0]", "[1.0,1,10e-1]");
        assertSame("{\"a\":1,\"b\":2,\"a\":3}", "{\"b\":2,\"a\":3}");
    }

    @Test
    public void testAnyOrderOfRequests()
    {
        ArrayValue outer = (ArrayValue) value("[[1,[2]],{\"a\":[2]},[]]");
        ContainerValue inner = (ContainerValue) outer.element(0);
        for (ContainerValue value : List.of(inner, outer, inner, (ContainerValue) outer.element(1), (ContainerValue) outer.element(2), outer))
            assertThat(TypedValueEncoder.containerHash(value)).isEqualTo(reference(value, false));
    }

    /**
     * As the literals of a filter that is kept.
     */
    @Test
    public void testThreadsHashTheSameValue() throws Exception
    {
        int threads = 4;
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        try
        {
            for (int i = 0; i < 500; i++)
            {
                ContainerValue value = container("[[" + i + ",[{}]],{\"a\":[2,[]]},[[[" + i + "]]]]");
                byte[] expected = reference(value, false);
                CyclicBarrier start = new CyclicBarrier(threads);
                List<Future<byte[]>> results = new ArrayList<>();
                for (int thread = 0; thread < threads; thread++)
                    results.add(executor.submit(() -> {
                        start.await();
                        return TypedValueEncoder.containerHash(value);
                    }));
                for (Future<byte[]> result : results)
                    assertThat(result.get()).isEqualTo(expected);
            }
        }
        finally
        {
            executor.shutdownNow();
        }
    }

    @Test
    public void testDeepValue() throws Exception
    {
        int depth = 1_000;
        ContainerValue current = container("[]");
        byte[] expected = reference(current, false);
        for (int i = 0; i < depth; i++)
        {
            current = ArrayValue.of(List.of(current));
            expected = concat(hex("60"), hash(concat(hex("6000000001"), expected)));
        }
        ContainerValue deepest = current;
        AtomicReference<byte[]> actual = new AtomicReference<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread thread = new Thread(null, () -> {
            try
            {
                actual.set(TypedValueEncoder.containerHash(deepest));
            }
            catch (Throwable t)
            {
                failure.set(t);
            }
        }, "small-stack", 256 << 10);
        thread.start();
        thread.join();
        assertThat(failure.get()).isNull();
        assertThat(actual.get()).isEqualTo(expected);
    }

    /**
     * Values that are equal can be one instance: it is hashed once, before the first container that needs it.
     */
    @Test
    public void testSharedValues()
    {
        ContainerValue value = container("[1]");
        byte[] expected = reference(value, false);
        for (int i = 0; i < 100; i++)
        {
            // the value is both a sibling and inside the next one
            value = ArrayValue.of(List.of(value, ArrayValue.of(List.of(value)), value));
            byte[] nested = concat(hex("60"), hash(concat(hex("6000000001"), expected)));
            expected = concat(hex("60"), hash(concat(hex("6000000003"), expected, nested, expected)));
        }
        assertThat(TypedValueEncoder.containerHash(value)).isEqualTo(expected);
    }

    /**
     * Against a direct transcription of the definition. Equal containers have the same bytes and the others do not.
     */
    @Test
    public void testRandomValues()
    {
        Map<String, String> textByBytes = new HashMap<>();
        Map<String, String> bytesByText = new HashMap<>();
        int equal = 0;
        for (int seed = 0; seed < 20_000; seed++)
        {
            String json = randomContainer(new Random(seed), 3);
            String description = "seed " + seed + ": " + json;
            ContainerValue value = container(json);
            byte[] bytes = TypedValueEncoder.containerHash(value);
            assertThat(bytes).as(description).isEqualTo(reference(value, false));
            assertThat(TypedValueEncoder.containerHash(value, 8)).as(description).isEqualTo(Arrays.copyOf(bytes, 9));

            // two values are equal when this text is the same
            String text = normalized(value);
            String hex = Hex.bytesToHex(bytes);
            String known = textByBytes.putIfAbsent(hex, text);
            assertThat(known == null ? text : known).as(description).isEqualTo(text);
            String knownBytes = bytesByText.putIfAbsent(text, hex);
            assertThat(knownBytes == null ? hex : knownBytes).as(description).isEqualTo(hex);
            equal += known == null ? 0 : 1;
        }
        assertThat(equal).isGreaterThan(1_000);
        assertThat(textByBytes.size()).isGreaterThan(5_000);
    }

    private static void assertContainerHash(String json, String expected)
    {
        assertThat(Hex.bytesToHex(TypedValueEncoder.containerHash(container(json)))).as(json).isEqualTo(expected);
    }

    static void assertHex(byte[] bytes, String expected)
    {
        assertThat(Hex.bytesToHex(bytes)).isEqualTo(expected);
    }

    private static void assertSame(String left, String right)
    {
        assertThat(TypedValueEncoder.containerHash(container(left)))
        .isEqualTo(TypedValueEncoder.containerHash(container(right)));
    }

    private static void assertDiffer(String left, String right)
    {
        assertThat(TypedValueEncoder.containerHash(container(left)))
        .isNotEqualTo(TypedValueEncoder.containerHash(container(right)));
    }

    private static ContainerValue container(String json)
    {
        return (ContainerValue) value(json);
    }

    static JsonValue value(String json)
    {
        try
        {
            ByteBuffer expression = ByteBuffer.wrap(utf8("{\"value\":" + json + '}'));
            return DocumentParser.parseExpression(expression, MAX_NUMBER_LENGTH).root().get("value");
        }
        catch (InvalidJsonException e)
        {
            throw new AssertionError(json, e);
        }
    }

    /**
     * @param isInHash whether the bytes are for the hash of the container of the value
     */
    private static byte[] reference(JsonValue value, boolean isInHash)
    {
        switch (value.kind())
        {
            case NULL:
                return hex("10");
            case BOOLEAN:
                return hex(((BooleanValue) value).value() ? "2001" : "2000");
            case NUMBER:
                Number number = ((NumberValue) value).canonical();
                if (number == null)
                    return concat(hex("3f"), withLength(((NumberValue) value).text()));
                if (number instanceof Long)
                    return concat(hex("30"), sortable((Long) number));
                return concat(hex("31"), sortable(NumericUtils.doubleToSortableLong((Double) number)));
            case DATE:
                return concat(hex("40"), sortable(((DateValue) value).millis()));
            case UUID:
                return hex("48" + Hex.bytesToHex(((TypedValue) value).comparableBytes()));
            case OBJECT_ID:
                return concat(hex("4c"), ((ObjectIdValue) value).bytes());
            case STRING:
                String text = ((TextValue) value).text();
                return concat(hex("50"), isInHash ? withLength(text) : utf8(text));
            case BINARY:
                return concat(hex("61"), hash(concat(hex("6100000001"), withLength("$binary"),
                                                     hex("50"), withLength(((TextValue) value).text()))));
            default:
                boolean isArray = value.kind() == Kind.ARRAY;
                byte[] tag = hex(isArray ? "60" : "61");
                ByteArrayOutputStream content = new ByteArrayOutputStream();
                content.writeBytes(tag);
                content.writeBytes(Ints.toByteArray(value.size()));
                for (int i = 0; i < value.size(); i++)
                {
                    if (!isArray)
                        content.writeBytes(withLength(((ObjectValue) value).name(i)));
                    content.writeBytes(reference(isArray ? ((ArrayValue) value).element(i)
                                                         : ((ObjectValue) value).value(i), true));
                }
                return concat(tag, hash(content.toByteArray()));
        }
    }

    private static byte[] withLength(String text)
    {
        byte[] utf8 = utf8(text);
        return concat(Ints.toByteArray(utf8.length), utf8);
    }

    private static byte[] sortable(long value)
    {
        byte[] bytes = new byte[Long.BYTES];
        NumericUtils.longToSortableBytes(value, bytes, 0);
        return bytes;
    }

    /**
     * @return a text that is the same for two values only when they are equal
     */
    private static String normalized(JsonValue value)
    {
        switch (value.kind())
        {
            case NULL:
                return "null";
            case BOOLEAN:
                return Boolean.toString(((BooleanValue) value).value());
            case NUMBER:
                Number number = ((NumberValue) value).canonical();
                return number == null ? "unrepresentable " + ((NumberValue) value).text() : normalized(number);
            case DATE:
                return "date " + ((DateValue) value).millis();
            case UUID:
                return "uuid " + ((TypedValue) value).text();
            case OBJECT_ID:
                return "object id " + Hex.bytesToHex(((ObjectIdValue) value).bytes());
            case STRING:
                return quoted(((TextValue) value).text());
            case BINARY:
                return "{\"$binary\":" + quoted(((TextValue) value).text()) + '}';
            case ARRAY:
                List<String> elements = new ArrayList<>();
                for (int i = 0; i < value.size(); i++)
                    elements.add(normalized(((ArrayValue) value).element(i)));
                return elements.toString();
            default:
                List<String> members = new ArrayList<>();
                for (int i = 0; i < value.size(); i++)
                    members.add(quoted(((ObjectValue) value).name(i)) + ':'
                                + normalized(((ObjectValue) value).value(i)));
                return '{' + String.join(",", members) + '}';
        }
    }

    private static String normalized(Number number)
    {
        BigDecimal exact = NumbersTest.exact(number);
        return "number " + (exact.signum() == 0 ? "0" : exact.stripTrailingZeros().toString());
    }

    private static String quoted(String text)
    {
        return '"' + text.replace("\"", "\\\"") + '"';
    }

    private static final String[] NAMES = { "a", "b", "", "a.b", "&", "0", "\u20ac", "\ud83d\ude00" };
    private static final String[] SCALARS = { "null", "true", "false", "0", "-0.0", "1", "1.0", "1e0",
                                              "9007199254740993", "9007199254740993.0", "9007199254740992",
                                              "\"\"", "\"a\"", "\"b\"", "\"\u20ac\\u0000\"", "\"\ud83d\ude00\"",
                                              "{\"$date\":1}", "{\"$date\":1.0}",
                                              "{\"$uuid\":\"01234567-89ab-cdef-0123-456789abcdef\"}",
                                              "{\"$uuid\":\"01234567-89AB-CDEF-0123-456789ABCDEF\"}",
                                              "\"01234567-89ab-cdef-0123-456789abcdef\"",
                                              "{\"$objectId\":\"0123456789abcdef01234567\"}",
                                              "{\"$objectId\":\"0123456789ABCDEF01234567\"}",
                                              "\"0123456789abcdef01234567\"" };
    private static final String[] HASHED_SCALARS = { "1e400", "1E400", "{\"$binary\":\"QQ==\"}",
                                                     "{\"$binary\":\"QQ\"}" };

    private static String randomContainer(Random random, int depth)
    {
        boolean isArray = random.nextBoolean();
        StringBuilder container = new StringBuilder(isArray ? "[" : "{");
        int size = random.nextInt(4);
        for (int i = 0; i < size; i++)
        {
            container.append(i == 0 ? "" : ",");
            if (!isArray)
                container.append('"').append(NAMES[random.nextInt(NAMES.length)]).append("\":");
            container.append(random.nextInt(10) == 0 ? HASHED_SCALARS[random.nextInt(HASHED_SCALARS.length)]
                                                     : randomValue(random, depth - 1));
        }
        return container.append(isArray ? ']' : '}').toString();
    }

    private static String randomValue(Random random, int depth)
    {
        int choice = depth == 0 ? 4 + random.nextInt(4) : random.nextInt(8);
        if (choice < 4)
            return randomContainer(random, depth);
        return choice == 4 ? NumbersTest.randomNumberInRange(random) : SCALARS[random.nextInt(SCALARS.length)];
    }

    static byte[] hash(byte[] bytes)
    {
        try
        {
            return Arrays.copyOf(MessageDigest.getInstance("SHA-256").digest(bytes), 16);
        }
        catch (NoSuchAlgorithmException e)
        {
            throw new AssertionError(e);
        }
    }

    static byte[] utf8(String text)
    {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    static byte[] concat(byte[]... parts)
    {
        return Bytes.concat(parts);
    }

    private static byte[] hex(String hex)
    {
        return Hex.hexToBytes(hex);
    }
}
