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
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.function.Predicate;
import java.util.regex.Pattern;

import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.InetAddressType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.SimpleDateType;
import org.apache.cassandra.db.marshal.TimeUUIDType;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.query.IdConditions;
import org.apache.cassandra.index.json.query.IdType;
import org.apache.cassandra.index.json.query.IdValue;
import org.apache.cassandra.index.json.query.QueryExpression;
import org.apache.cassandra.index.json.query.QueryExpressionParser;
import org.apache.cassandra.index.json.text.Texts;
import org.apache.cassandra.serializers.MarshalException;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Compares the matcher with a small evaluator of the operators as they are defined. It shares no code with the index:
 * its values are Java objects, made together with their texts, and it applies the filter as it is written, with every
 * {@code $not} and every constant. A failure names the seed.
 * <p>
 * The seeds are those from {@value #FIRST_SEED_PROPERTY}, 0 by default, and the number of filters is
 * {@value #FILTERS_PROPERTY}, 30,000 by default.
 */
public class RandomMatcherTest
{
    private static final Logger logger = LoggerFactory.getLogger(RandomMatcherTest.class);

    private static final String FIRST_SEED_PROPERTY = "cassandra.test.json_matcher.first_seed";
    private static final String FILTERS_PROPERTY = "cassandra.test.json_matcher.filters";
    private static final int FILTERS = 30_000;
    private static final int DOCUMENTS = 40;
    private static final int SHORT_NUMBERS = 25;

    private static final BigDecimal MIN_LONG = BigDecimal.valueOf(Long.MIN_VALUE);
    private static final BigDecimal MAX_LONG = BigDecimal.valueOf(Long.MAX_VALUE);

    private static final String[] NAMES = { "a", "a", "b", "b", "", "0", "1", "00", "a.b", "&", "_id" };
    private static final String[][] PATHS = { { "a" }, { "a" }, { "b" }, { "a", "b" }, { "a", "0" }, { "a", "1", "b" },
                                              { "b", "a" }, { "b", "a", "0" }, { "", "a" }, { "a", "" }, { "a", "00" },
                                              { "a.b" }, { "&", "a" }, { "a", "_id" }, { "0" } };
    /** In a filter for an element. */
    private static final String[][] ITSELF = { {} };

    private static final List<Value> SCALARS = List.of(
        new Value("null", Null.NULL), new Value("null", Null.NULL), new Value("true", true), new Value("false", false),
        number("0"), number("-0.0"), number("1"), number("1.0"), number("1"), number("2.5"), number("-3e0"),
        number("9007199254740992"), number("9007199254740993"), number("9223372036854775807"),
        number("9223372036854775808"), number("1152921504606847076.5"),
        string(""), string("x"), string("x"), string("xy"), string("xxy"), string("xyxyxx"), string("1"), string("\ue000"), string("\ud83d\ude00"),
        string("\ufffd"), new Value("{\"$date\":1}", new Date(1)), new Value("{\"$date\":-2.0}", new Date(-2)),
        objectId("0123456789ABCDEF01234567"), objectId("0123456789abcdef01234567"), string("0123456789abcdef01234567"),
        objectId("8123456789abcdef01234567"),
        uuid(Ids.FIRST), uuid(Ids.FIRST.toUpperCase()), string(Ids.FIRST),
        uuid("db6962dd-3f90-4c93-8f61-eabfa4a803e2"), uuid("5b6962dd-3f90-4c93-0f61-eabfa4a803e2"));
    /** Only in documents that bypassed validation, but for the numbers of more than 25 characters. */
    private static final List<Value> UNUSUAL_SCALARS = List.of(
        new Value("{\"$binary\":\"eA==\"}", ByteBuffer.wrap(new byte[]{ 'x' })),
        number("1e400"), number("0.1" + "0".repeat(100)), new Value("\"\\ud800\"", "\ufffd"),
        new Value("{\"$date\":1.5}", Map.of("$date", number("1.5").content)),
        new Value("{\"$date\":1,\"$date\":\"x\"}", Map.of("$date", "x")),
        new Value("{\"$date\":\"x\",\"$date\":1}", new Date(1)),
        number("1.000000000000000000000000001"), number("12345678901234567890123456"));
    private static final String[] INVALID_DOCUMENTS = { "", "[]", "1", "{", "{}}", "{\"a\":1,}", "{\"\\udc00\":1}" };
    /** Keys that the types accept but no literal names. */
    private static final Map<AbstractType<?>, byte[]> UNUSUAL_KEYS =
        Map.of(UTF8Type.instance, new byte[]{ (byte) 0xED, (byte) 0xA0, (byte) 0x80 },
               DoubleType.instance, bytes(DoubleType.instance, Double.NaN),
               FloatType.instance, bytes(FloatType.instance, Float.NEGATIVE_INFINITY),
               DecimalType.instance, new byte[]{ 0, 0, 0, 1 },
               IntegerType.instance, bytes(IntegerType.instance, BigInteger.TEN.pow(120)));
    private static final String[] PATTERNS = { "x%", "%x", "%y%", "x", "_", "_%", "x_", "%_y", "%x%x", "\ud83d\ude00%", "0123%4567", "5b6962dd%" };
    /** With the same meaning in {@link Pattern}. */
    private static final String[] EXPRESSIONS = { ".*", "", "x*", "(xy?)+", ".*x", "[^x].*", "x|yx?", ".", "0123.*4567", "[0-9a-f]{24}", "\ud83d\ude00.*" };
    private static final String[] WORDS = { "x", "xy", "xyx", "yxy", "xyxxyx", Ids.FIRST, "0123456789abcdef01234567", "abcdefg", "\ud83d\ude00x1" };
    private static final long[] SIZES = { 0, 1, 2, 3, 2147483648L, 4294967297L };

    private enum Null
    {
        NULL
    }

    private enum Unrepresentable
    {
        NUMBER
    }

    @Test
    public void testRandomFilters() throws Exception
    {
        long firstSeed = property(FIRST_SEED_PROPERTY, 0);
        int filters = (int) property(FILTERS_PROPERTY, FILTERS);
        logger.info("Filters from the seed {}: {}", firstSeed, filters);
        long[] counts = compare(firstSeed, filters);
        // both results are frequent, also of filters that have a condition on the key
        for (long count : counts)
            assertThat(count).isGreaterThan(filters * DOCUMENTS / 20);
    }

    /**
     * Of a run of this test only: the node never reads it.
     */
    private static long property(String name, long defaultValue)
    {
        return Long.getLong(name, defaultValue); // checkstyle: suppress nearby 'blockSystemPropertyUsage'
    }

    /**
     * Any key that its type accepts, also one that no literal can name, is in a range or out of it, and equal to a
     * literal or not, without an error.
     */
    @Test
    public void testRandomKeyBytes() throws Exception
    {
        Map<AbstractType<?>, String> literals = new LinkedHashMap<>();
        literals.put(Int32Type.instance, "1");
        literals.put(LongType.instance, "-1");
        literals.put(UTF8Type.instance, "\"\u00e9\"");
        literals.put(AsciiType.instance, "\"a\"");
        literals.put(DoubleType.instance, "1.5");
        literals.put(FloatType.instance, "-1.5");
        literals.put(DecimalType.instance, "1.5");
        literals.put(IntegerType.instance, "1");
        literals.put(BooleanType.instance, "true");
        literals.put(TimestampType.instance, "{\"$date\":1}");
        literals.put(UUIDType.instance, "{\"$uuid\":\"" + Ids.FIRST + "\"}");
        literals.put(TimeUUIDType.instance, '"' + Ids.SECOND + '"');
        literals.put(BytesType.instance, "\"0x01\"");
        literals.put(SimpleDateType.instance, "\"2026-12-22\"");
        literals.put(InetAddressType.instance, "\"127.0.0.1\"");
        Random random = new Random(0);
        for (Map.Entry<AbstractType<?>, String> literal : literals.entrySet())
        {
            AbstractType<?> type = literal.getKey();
            IdType idType = new IdType(type, Matchers.MAX_NUMBER_LENGTH);
            boolean isOrdered = idType.isOrdered();
            Map<String, JsonMatcher> matchers = new LinkedHashMap<>();
            for (String operator : List.of("$eq", "$ne", "$in", "$nin", "$gt", "$gte", "$lt", "$lte"))
            {
                if (isOrdered || !operator.startsWith("$g") && !operator.startsWith("$l"))
                {
                    String operand = operator.endsWith("in") ? '[' + literal.getValue() + ']' : literal.getValue();
                    String filter = "{\"_id\":{\"" + operator + "\":" + operand + "}}";
                    matchers.put(operator, Matchers.onCoordinator(filter, type));
                }
            }
            byte[] named = literalKey(type, literal.getValue());
            int keys = 0;
            int unordered = 0;
            for (int attempt = 0; keys < 2_000; attempt++)
            {
                byte[] bytes = attempt % 100 == 0 ? named : attempt % 100 == 1 ? UNUSUAL_KEYS.get(type) : null;
                if (bytes == null)
                    bytes = randomKey(random, type);
                ByteBuffer key = ByteBuffer.wrap(bytes);
                try
                {
                    type.validate(key);
                }
                catch (MarshalException e)
                {
                    continue;
                }
                keys++;
                String description = type.asCQL3Type() + " key " + new Key(null, bytes, null);
                Map<String, Boolean> results = new HashMap<>();
                for (Map.Entry<String, JsonMatcher> matcher : matchers.entrySet())
                    results.put(matcher.getKey(), matcher.getValue().matches(key, Matchers.utf8("{}")));
                boolean isEqual = Arrays.equals(bytes, named);
                assertThat(results.get("$eq")).as(description).isEqualTo(isEqual);
                assertThat(results.get("$in")).as(description).isEqualTo(isEqual);
                assertThat(results.get("$ne")).as(description).isEqualTo(!isEqual);
                assertThat(results.get("$nin")).as(description).isEqualTo(!isEqual);
                if (!isOrdered)
                    continue;
                // an unrepresentable number is outside every range
                IdValue value = idType.value(key);
                boolean isOutside = value.kind() == JsonValue.Kind.NUMBER && value.number() == null;
                unordered += isOutside ? 1 : 0;
                assertThat(results.get("$gt")).as(description).isEqualTo(!isOutside && !results.get("$lte"));
                assertThat(results.get("$gte")).as(description).isEqualTo(!isOutside && !results.get("$lt"));
                if (results.get("$gt"))
                    assertThat(results.get("$gte")).as(description).isTrue();
                if (isEqual)
                    assertThat(results.get("$gte") && results.get("$lte")).as(description).isTrue();
            }
            if (UNUSUAL_KEYS.containsKey(type) && type != UTF8Type.instance)
                assertThat(unordered).as(type.asCQL3Type().toString()).isPositive();
        }
    }

    private static byte[] literalKey(AbstractType<?> type, String literal) throws Exception
    {
        ByteBuffer text = Matchers.utf8("{\"filter\":{\"_id\":" + literal + "}}");
        QueryExpression expression = QueryExpressionParser.parseStatement(text, Matchers.MAX_NUMBER_LENGTH, Texts.NO_PATHS);
        IdConditions conditions = new IdConditions(expression, new IdType(type, Matchers.MAX_NUMBER_LENGTH));
        ByteBuffer key = conditions.restriction().iterator().next();
        byte[] bytes = new byte[key.remaining()];
        key.duplicate().get(bytes);
        return bytes;
    }

    /**
     * @return bytes of a length that the type may accept, often with the start of a well-formed character
     */
    private static byte[] randomKey(Random random, AbstractType<?> type)
    {
        int[] lengths = { 1, 2, 3, 4, 5, 8, 9, 16, 17 };
        byte[] bytes = new byte[lengths[random.nextInt(lengths.length)]];
        random.nextBytes(bytes);
        if (random.nextBoolean())
        {
            // text: mostly ASCII, an encoded surrogate, or a character of two or three bytes
            for (int i = 0; i < bytes.length; i++)
                bytes[i] &= 0x7F;
            int position = random.nextInt(bytes.length);
            byte[][] sequences = { { (byte) 0xED, (byte) 0xA0, (byte) 0x80 }, { (byte) 0xC3, (byte) 0xA9 },
                                   { (byte) 0xEE, (byte) 0x80, (byte) 0x80 }, { (byte) 0xC0, (byte) 0x80 } };
            byte[] sequence = sequences[random.nextInt(sequences.length)];
            System.arraycopy(sequence, 0, bytes, position, Math.min(sequence.length, bytes.length - position));
        }
        return bytes;
    }

    /**
     * @return the pairs that do not match and those that do, then the same of the filters that use the key
     */
    static long[] compare(long firstSeed, int filters) throws Exception
    {
        long[] counts = new long[4];
        for (long seed = firstSeed; seed < firstSeed + filters; seed++)
        {
            Random random = new Random(seed);
            KeyType keyType = KeyType.values()[random.nextInt(KeyType.values().length)];
            int maxLength = random.nextInt(4) == 0 ? SHORT_NUMBERS : Matchers.MAX_NUMBER_LENGTH;
            Node filter = Node.filter(random, 3, keyType, PATHS);
            JsonMatcher matcher = Matchers.onCoordinator(filter.text, keyType.type, maxLength);
            boolean usesKey = filter.text.contains("\"_id\":");
            for (int i = 0; i < DOCUMENTS; i++)
            {
                Key key = keyType.keys.get(random.nextInt(keyType.keys.size()));
                ByteBuffer serializedKey = Matchers.buffer(key.bytes, random.nextInt(4));
                Value document = document(random);
                ByteBuffer text = document.text == null
                                  ? null
                                  : Matchers.buffer(document.text.getBytes(StandardCharsets.UTF_8), random.nextInt(4));
                boolean expected = document.content != null
                                   && filter.matches(document.content, key, false, maxLength);
                boolean actual = matcher.matches(serializedKey, text);
                if (document.content != null)
                {
                    JsonValue.ObjectValue root = DocumentParser.parse(text, maxLength, DocumentParser.UNLIMITED_VALUES).root();
                    boolean full = matcher.matchesParsed(serializedKey, new MatchedDocument(root, Texts.NO_PATHS));
                    if (actual != full)
                        throw new AssertionError(String.format("seed %d: %s on %s with the key %s gives %s with the whole document",
                                                               seed, filter.text, document.text, key, full));
                }
                if (actual != expected)
                    throw new AssertionError(String.format("seed %d: %s on %s with the key %s and numbers of %d " +
                                                           "characters gives %s, not %s",
                                                           seed, filter.text, document.text, key, maxLength,
                                                           actual, expected));
                counts[(usesKey ? 2 : 0) + (expected ? 1 : 0)]++;
            }
        }
        return counts;
    }

    /**
     * @return a content of {@code null} when the document is not valid
     */
    private static Value document(Random random)
    {
        int choice = random.nextInt(50);
        if (choice == 0)
            return new Value(null, null);
        if (choice == 1)
            return new Value(INVALID_DOCUMENTS[random.nextInt(INVALID_DOCUMENTS.length)], null);
        return object(random, 3, true, true);
    }

    private static Value value(Random random, int depth, boolean isDocument)
    {
        int choice = depth == 0 ? 0 : random.nextInt(5);
        if (choice < 2)
        {
            if (isDocument && random.nextInt(6) == 0)
                return UNUSUAL_SCALARS.get(random.nextInt(UNUSUAL_SCALARS.size()));
            return SCALARS.get(random.nextInt(SCALARS.size()));
        }
        if (choice == 4)
            return object(random, depth, isDocument, false);

        List<String> texts = new ArrayList<>();
        List<Object> elements = new ArrayList<>();
        for (int i = random.nextInt(4); i > 0; i--)
        {
            Value element = value(random, depth - 1, isDocument);
            texts.add(element.text);
            elements.add(element.content);
        }
        return new Value('[' + String.join(",", texts) + ']', elements);
    }

    /**
     * @param isDocument whether a name can be repeated
     */
    private static Value object(Random random, int depth, boolean isDocument, boolean isRoot)
    {
        List<String> texts = new ArrayList<>();
        Map<String, Object> members = new LinkedHashMap<>();
        for (int i = random.nextInt(isRoot ? 6 : 4); i > 0; i--)
        {
            String name = NAMES[random.nextInt(NAMES.length)];
            if (members.containsKey(name) && !isDocument)
                continue;
            Value value = value(random, depth - 1, isDocument);
            texts.add('"' + name + "\":" + value.text);
            members.remove(name);
            members.put(name, value.content);
        }
        return new Value('{' + String.join(",", texts) + '}', members);
    }

    /**
     * The content is a {@link Null}, a {@link Boolean}, a {@link NumberText}, a {@link String}, a {@link Date}, a
     * {@link UUID}, a {@link BigInteger} for an object id, a {@link ByteBuffer}, a {@link List} or a {@link Map}.
     */
    private static final class Value
    {
        private final String text;
        private final Object content;

        private Value(String text, Object content)
        {
            this.text = text;
            this.content = content;
        }
    }

    /**
     * A number as it is written, whose value depends on the length limit.
     */
    private static final class NumberText
    {
        private final String text;

        private NumberText(String text)
        {
            this.text = text;
        }

        /**
         * @return its canonical value, or {@link Unrepresentable#NUMBER}
         */
        private Object value(int maxLength)
        {
            if (text.length() > maxLength || Double.isInfinite(Double.parseDouble(text)))
                return Unrepresentable.NUMBER;
            return canonical(new BigDecimal(text));
        }
    }

    private static Value uuid(String text)
    {
        return new Value("{\"$uuid\":\"" + text + "\"}", UUID.fromString(text));
    }

    private static Value objectId(String text)
    {
        return new Value("{\"$objectId\":\"" + text + "\"}", new BigInteger(text, 16));
    }

    private static Value string(String text)
    {
        return new Value('"' + text + '"', text);
    }

    private static Value number(String text)
    {
        return new Value(text, new NumberText(text));
    }

    private static BigDecimal canonical(BigDecimal exact)
    {
        if (exact.signum() == 0)
            return BigDecimal.ZERO;
        BigDecimal integer = new BigDecimal(exact.toBigInteger());
        if (integer.compareTo(exact) == 0 && integer.compareTo(MIN_LONG) >= 0 && integer.compareTo(MAX_LONG) <= 0)
            return integer;
        return new BigDecimal(exact.doubleValue());
    }

    /**
     * @return the content, with a number replaced by its value
     */
    private static Object resolve(Object content, int maxLength)
    {
        return content instanceof NumberText ? ((NumberText) content).value(maxLength) : content;
    }

    private static boolean isEqual(Object left, Object right, int maxLength)
    {
        left = resolve(left, maxLength);
        right = resolve(right, maxLength);
        if (left == Unrepresentable.NUMBER || right == Unrepresentable.NUMBER)
            return false;
        if (left instanceof BigDecimal && right instanceof BigDecimal)
            return ((BigDecimal) left).compareTo((BigDecimal) right) == 0;
        if (left instanceof List && right instanceof List)
            return areEqual((List<?>) left, (List<?>) right, maxLength);
        if (left instanceof Map && right instanceof Map)
        {
            Map<?, ?> leftMembers = (Map<?, ?>) left;
            Map<?, ?> rightMembers = (Map<?, ?>) right;
            return new ArrayList<>(leftMembers.keySet()).equals(new ArrayList<>(rightMembers.keySet()))
                   && areEqual(leftMembers.values(), rightMembers.values(), maxLength);
        }
        return left.equals(right);
    }

    private static boolean areEqual(Iterable<?> left, Iterable<?> right, int maxLength)
    {
        Iterator<?> others = right.iterator();
        for (Object value : left)
        {
            if (!others.hasNext() || !isEqual(value, others.next(), maxLength))
                return false;
        }
        return !others.hasNext();
    }

    private static boolean isScalar(Object content)
    {
        return !(content instanceof List) && !(content instanceof Map);
    }

    private static boolean hasElement(Object content, Object literal, int maxLength)
    {
        if (content instanceof List)
        {
            for (Object element : (List<?>) content)
            {
                if (isEqual(element, literal, maxLength))
                    return true;
            }
        }
        return false;
    }

    private static boolean isInRange(String operator, Object value, Object bound, int maxLength)
    {
        value = resolve(value, maxLength);
        bound = resolve(bound, maxLength);
        int order;
        if (value instanceof BigDecimal && bound instanceof BigDecimal)
            order = ((BigDecimal) value).compareTo((BigDecimal) bound);
        else if (value instanceof String && bound instanceof String)
            order = Arrays.compareUnsigned(((String) value).getBytes(StandardCharsets.UTF_8),
                                           ((String) bound).getBytes(StandardCharsets.UTF_8));
        else if (value instanceof byte[] && bound instanceof byte[])
            order = Arrays.compareUnsigned((byte[]) value, (byte[]) bound);
        else if (value instanceof Boolean && bound instanceof Boolean)
            order = ((Boolean) value).compareTo((Boolean) bound);
        else if (value instanceof UUID && bound instanceof UUID)
            order = UUIDType.instance.compare(UUIDType.instance.decompose((UUID) value), UUIDType.instance.decompose((UUID) bound));
        else if (value instanceof BigInteger && bound instanceof BigInteger)
            order = ((BigInteger) value).compareTo((BigInteger) bound);
        else if (value instanceof Date && bound instanceof Date)
            order = ((Date) value).compareTo((Date) bound);
        else
            return false;
        switch (operator)
        {
            case "$gt":
                return order > 0;
            case "$gte":
                return order >= 0;
            case "$lt":
                return order < 0;
            case "$lte":
                return order <= 0;
            default:
                throw new AssertionError(operator);
        }
    }

    /**
     * A partition key, or a literal on {@code _id}.
     */
    private static final class Key
    {
        /** For a literal; {@code null} for a key that no literal names. */
        private final String text;
        /** Empty for a literal that is equal to no key. */
        private final byte[] bytes;
        /**
         * The value that has the order of the key: a {@link NumberText} or a {@link BigDecimal}, an
         * {@link Unrepresentable}, the bytes of a string, a {@link Boolean} or a {@link Date}; {@code null} for a
         * type without an order.
         */
        private final Object order;

        private Key(String text, byte[] bytes, Object order)
        {
            this.text = text;
            this.bytes = bytes;
            this.order = order;
        }

        private static Key of(AbstractType<?> type, Object value, Object order)
        {
            return new Key(null, bytes(type, value), order);
        }

        @Override
        public String toString()
        {
            StringBuilder hexadecimal = new StringBuilder();
            for (byte b : bytes)
                hexadecimal.append(String.format("%02x", b));
            return hexadecimal.toString();
        }
    }

    @SuppressWarnings("unchecked")
    private static byte[] bytes(AbstractType<?> type, Object value)
    {
        ByteBuffer serialized = ((AbstractType<Object>) type).decompose(value);
        byte[] bytes = new byte[serialized.remaining()];
        serialized.duplicate().get(bytes);
        return bytes;
    }

    private static Key text(String text)
    {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        return new Key('"' + text + '"', bytes, bytes);
    }

    private static Key date(long millis)
    {
        return new Key("{\"$date\":" + millis + '}', bytes(TimestampType.instance, new Date(millis)), new Date(millis));
    }

    /**
     * The types of the partition key: the keys of each, and the literals that can be written for one.
     */
    private enum KeyType
    {
        INT(Int32Type.instance,
            List.of(Key.of(Int32Type.instance, -1, new NumberText("-1")),
                    Key.of(Int32Type.instance, 0, new NumberText("0")),
                    Key.of(Int32Type.instance, 1, new NumberText("1")),
                    Key.of(Int32Type.instance, 2, new NumberText("2"))),
            List.of(new Key("-1", bytes(Int32Type.instance, -1), new NumberText("-1")),
                    new Key("0", bytes(Int32Type.instance, 0), new NumberText("0")),
                    new Key("1.0", bytes(Int32Type.instance, 1), new NumberText("1.0")),
                    new Key("2", bytes(Int32Type.instance, 2), new NumberText("2")))),
        TEXT(UTF8Type.instance,
             List.of(text("a"), text("x"), text("\ue000"), text("\ud83d\ude00"),
                     // an encoded surrogate, which the type accepts
                     new Key(null, new byte[]{ (byte) 0xED, (byte) 0xA0, (byte) 0x80 },
                             new byte[]{ (byte) 0xED, (byte) 0xA0, (byte) 0x80 })),
             List.of(text(""), text("a"), text("x"), text("\ud7ff"), text("\ue000"), text("\ud83d\ude00"))),
        TIMESTAMP(TimestampType.instance,
                  List.of(date(-1), date(0), date(1), date(Long.MAX_VALUE)),
                  List.of(date(-1), date(0), date(1), date(Long.MAX_VALUE))),
        DOUBLE(DoubleType.instance,
               List.of(Key.of(DoubleType.instance, 0.0, BigDecimal.ZERO),
                       Key.of(DoubleType.instance, -0.0, BigDecimal.ZERO),
                       Key.of(DoubleType.instance, 1.5, new BigDecimal("1.5")),
                       Key.of(DoubleType.instance, 0x1p53, new BigDecimal(0x1p53)),
                       Key.of(DoubleType.instance, Double.NaN, Unrepresentable.NUMBER),
                       Key.of(DoubleType.instance, Double.POSITIVE_INFINITY, Unrepresentable.NUMBER),
                       Key.of(DoubleType.instance, Double.NEGATIVE_INFINITY, Unrepresentable.NUMBER)),
               // a literal first takes the type of the key
               List.of(doubleLiteral("0"), doubleLiteral("-0.0"), doubleLiteral("1.5"), doubleLiteral("-2"),
                       doubleLiteral("9007199254740993"))),
        DECIMAL(DecimalType.instance,
                List.of(decimalKey("1.1"), decimalKey("1.10"), decimalKey("2"), decimalKey("1E+300"),
                        decimalKey("1" + "0".repeat(120)),
                        // a scale without digits
                        new Key(null, new byte[]{ 0, 0, 0, 1 }, Unrepresentable.NUMBER)),
                List.of(decimalLiteral("1.1"), decimalLiteral("1.10"), decimalLiteral("2"), decimalLiteral("-0.5"))),
        VARINT(IntegerType.instance,
               List.of(Key.of(IntegerType.instance, BigInteger.valueOf(-5), new NumberText("-5")),
                       Key.of(IntegerType.instance, BigInteger.ONE, new NumberText("1")),
                       Key.of(IntegerType.instance, BigInteger.TEN.pow(120), Unrepresentable.NUMBER)),
               List.of(new Key("-5", bytes(IntegerType.instance, BigInteger.valueOf(-5)), new NumberText("-5")),
                       new Key("1", bytes(IntegerType.instance, BigInteger.ONE), new NumberText("1")),
                       new Key("3", bytes(IntegerType.instance, BigInteger.valueOf(3)), new NumberText("3")))),
        BOOLEAN(BooleanType.instance,
                List.of(Key.of(BooleanType.instance, false, false), Key.of(BooleanType.instance, true, true)),
                List.of(new Key("false", bytes(BooleanType.instance, false), false),
                        new Key("true", bytes(BooleanType.instance, true), true))),
        UUID_(UUIDType.instance,
              List.of(Key.of(UUIDType.instance, UUID.fromString(Ids.FIRST), null),
                      Key.of(UUIDType.instance, UUID.fromString(Ids.SECOND), null)),
              List.of(new Key("{\"$uuid\":\"" + Ids.FIRST + "\"}", bytes(UUIDType.instance, UUID.fromString(Ids.FIRST)),
                              null),
                      new Key('"' + Ids.SECOND.toUpperCase() + '"',
                              bytes(UUIDType.instance, UUID.fromString(Ids.SECOND)), null),
                      new Key("\"\"", new byte[0], null))),
        BLOB(BytesType.instance,
             List.of(new Key(null, new byte[]{ (byte) 0xCA, (byte) 0xFE }, null), new Key(null, new byte[]{ 0 }, null)),
             List.of(new Key("\"0xcafe\"", new byte[]{ (byte) 0xCA, (byte) 0xFE }, null),
                     new Key("\"0x01\"", new byte[]{ 1 }, null), new Key("\"0x\"", new byte[0], null))),
        /** Of several columns: {@code _id} is not accepted. */
        COMPOSITE(null, List.of(new Key(null, new byte[]{ 0, 1, 7, 0 }, null)), List.of());

        private final AbstractType<?> type;
        private final List<Key> keys;
        private final List<Key> literals;

        KeyType(AbstractType<?> type, List<Key> keys, List<Key> literals)
        {
            this.type = type;
            this.keys = keys;
            this.literals = literals;
        }

        private boolean isOrdered()
        {
            return literals.get(0).order != null;
        }
    }

    private static final class Ids
    {
        private static final String FIRST = "5b6962dd-3f90-4c93-8f61-eabfa4a803e2";
        private static final String SECOND = "50554d6e-29bb-11e5-b345-feff819cdc9f";
    }

    private static Key doubleLiteral(String text)
    {
        double value = Double.parseDouble(text);
        return new Key(text, bytes(DoubleType.instance, value), new BigDecimal(value));
    }

    private static Key decimalKey(String text)
    {
        BigDecimal value = new BigDecimal(text);
        return new Key(null, bytes(DecimalType.instance, value), new NumberText(value.toString()));
    }

    private static Key decimalLiteral(String text)
    {
        return new Key(text, bytes(DecimalType.instance, new BigDecimal(text)), new NumberText(text));
    }

    /**
     * A part of a filter: one operator, with a path and its literals, or a group of others.
     */
    private static final class Node
    {
        /** {@code $and} also for a filter object, and for the operators on one path. */
        private final String operator;
        private final String text;
        private final List<Node> members;
        /** {@code null} for the key. */
        private final String[] path;
        /** {@link Key}s on the key. */
        private final List<Object> literals;

        private Node(String operator, String text, List<Node> members, String[] path, List<Object> literals)
        {
            this.operator = operator;
            this.text = text;
            this.members = members;
            this.path = path;
            this.literals = literals;
        }

        /**
         * @param keyType {@code null} in a filter for an element
         */
        private static Node filter(Random random, int depth, KeyType keyType, String[][] paths)
        {
            List<Node> members = new ArrayList<>();
            List<String> texts = new ArrayList<>();
            Set<String> names = new HashSet<>();
            int size = random.nextInt(20) == 0 ? 0 : 1 + random.nextInt(2);
            for (int i = 0; i < size; i++)
            {
                int choice = random.nextInt(depth == 0 ? 6 : 10);
                String name;
                Node member;
                if (choice >= 6)
                {
                    name = choice == 6 ? "$and" : choice == 7 ? "$not" : "$or";
                    member = group(random, name, depth - 1, keyType, paths);
                }
                else
                {
                    String[] path = choice == 0 && keyType != null && keyType.type != null ? null : paths[random.nextInt(paths.length)];
                    name = path == null ? "_id" : escape(path);
                    member = operators(random, path, depth, keyType);
                }
                if (names.add(name))
                {
                    members.add(member);
                    texts.add('"' + name + "\":" + member.text);
                }
            }
            return new Node("$and", '{' + String.join(",", texts) + '}', members, null, null);
        }

        private static Node group(Random random, String operator, int depth, KeyType keyType, String[][] paths)
        {
            if (operator.equals("$not"))
            {
                Node filter = filter(random, depth, keyType, paths);
                return new Node(operator, filter.text, List.of(filter), null, null);
            }
            List<Node> members = new ArrayList<>();
            List<String> texts = new ArrayList<>();
            for (int i = random.nextInt(4); i > 0; i--)
            {
                Node member = filter(random, depth, keyType, paths);
                members.add(member);
                texts.add(member.text);
            }
            return new Node(operator, '[' + String.join(",", texts) + ']', members, null, null);
        }

        /**
         * @return one operator in four as an implicit {@code $eq}, else an object of operators
         */
        private static Node operators(Random random, String[] path, int depth, KeyType keyType)
        {
            KeyType onKey = path == null ? keyType : null;
            if (random.nextInt(4) == 0)
            {
                List<Object> literals = new ArrayList<>();
                String literal = literal(random, false, onKey, literals);
                return new Node("$and", literal, List.of(new Node("$eq", null, null, path, literals)), null, null);
            }

            String[] operators = { "$eq", "$ne", "$in", "$nin", "$exists", "$gt", "$gte", "$lt", "$lte", "$all",
                                   "$size", "$like", "$like", "$fuzzy", "$regexp", "$elemMatch", "$null", "$hasValue" };
            int choices = path != null ? operators.length : keyType.isOrdered() ? 9 : 5;
            List<Node> members = new ArrayList<>();
            List<String> texts = new ArrayList<>();
            Set<String> names = new HashSet<>();
            for (int i = random.nextInt(4) == 0 ? 2 : 1; i > 0; i--)
            {
                String operator = operators[random.nextInt(choices)];
                if (!names.add(operator))
                    continue;
                if (operator.equals("$elemMatch") && depth > 0 && random.nextInt(4) != 0)
                {
                    Node filter = filterForElement(random, depth - 1);
                    texts.add("\"$elemMatch\":" + filter.text);
                    members.add(new Node(operator, null, List.of(filter), path, null));
                    continue;
                }
                List<Object> literals = new ArrayList<>();
                String operand = operand(random, operator, onKey, literals);
                texts.add('"' + operator + "\":" + operand);
                members.add(new Node(operator, null, null, path, literals));
            }
            return new Node("$and", '{' + String.join(",", texts) + '}', members, null, null);
        }

        private static Node filterForElement(Random random, int depth)
        {
            String[][] paths = random.nextInt(3) == 0 ? ITSELF : PATHS;
            Node filter;
            do
            {
                filter = filter(random, depth, null, paths);
            }
            while (filter.members.isEmpty());
            return filter;
        }

        private static String operand(Random random, String operator, KeyType keyType, List<Object> literals)
        {
            switch (operator)
            {
                case "$exists":
                case "$null":
                case "$hasValue":
                    boolean exists = random.nextBoolean();
                    literals.add(exists);
                    return Boolean.toString(exists);
                case "$like":
                case "$fuzzy":
                case "$regexp":
                    String[] patterns = operator.equals("$like") ? PATTERNS : operator.equals("$fuzzy") ? WORDS : EXPRESSIONS;
                    String pattern = patterns[random.nextInt(patterns.length)];
                    literals.add(pattern);
                    return '"' + pattern + '"';
                case "$elemMatch":
                    String range = List.of("$gt", "$gte", "$lt", "$lte", "$eq").get(random.nextInt(5));
                    literals.add(range);
                    return "{\"" + range + "\":" + literal(random, !range.equals("$eq"), keyType, literals) + '}';
                case "$size":
                    long size = SIZES[random.nextInt(SIZES.length)];
                    literals.add(size);
                    if (random.nextBoolean())
                        return size + ".0";
                    String bound = List.of("$gt", "$gte", "$lt", "$lte").get(random.nextInt(4));
                    literals.add(bound);
                    return "{\"" + bound + "\":" + size + '}';
                case "$in":
                case "$nin":
                case "$all":
                    List<String> texts = new ArrayList<>();
                    for (int i = random.nextInt(4) + (operator.equals("$all") ? 1 : 0); i > 0; i--)
                        texts.add(literal(random, false, keyType, literals));
                    return '[' + String.join(",", texts) + ']';
                default:
                    return literal(random, operator.startsWith("$g") || operator.startsWith("$l"), keyType, literals);
            }
        }

        private static String literal(Random random, boolean isBound, KeyType keyType, List<Object> literals)
        {
            if (keyType != null)
            {
                Key literal = keyType.literals.get(random.nextInt(keyType.literals.size()));
                literals.add(literal);
                return literal.text;
            }
            Value literal;
            do
            {
                literal = value(random, isBound ? 0 : 2, false);
            }
            while (isBound && literal.content == Null.NULL);
            literals.add(literal.content);
            return literal.text;
        }

        private static String escape(String[] path)
        {
            List<String> segments = new ArrayList<>();
            for (String segment : path)
                segments.add(segment.replace("&", "&&").replace(".", "&."));
            return String.join(".", segments);
        }

        private boolean matches(Object document, Key key, boolean isNegated, int maxLength)
        {
            switch (operator)
            {
                case "$not":
                    return members.get(0).matches(document, key, !isNegated, maxLength);
                case "$and":
                case "$or":
                    // under a negation each is the other one
                    boolean needsAll = operator.equals("$and") != isNegated;
                    for (Node member : members)
                    {
                        if (member.matches(document, key, isNegated, maxLength) != needsAll)
                            return !needsAll;
                    }
                    return needsAll;
                case "$gt":
                case "$gte":
                case "$lt":
                case "$lte":
                    return isInRange(operator, document, key, maxLength) != isNegated;
                case "$elemMatch":
                    if (members == null)
                        return isSatisfied(valueAt(document, key), maxLength) != isNegated;
                    Object array = valueAt(document, key);
                    Node filter = members.get(0);
                    return (array instanceof List && ((List<?>) array).stream().anyMatch(element -> (element instanceof Map || !filter.namesMembers()) && filter.matches(element, null, false, maxLength))) != isNegated;
                case "$ne":
                case "$nin":
                    return isSatisfied(valueAt(document, key), maxLength) == isNegated;
                default:
                    return isSatisfied(valueAt(document, key), maxLength) != isNegated;
            }
        }

        /**
         * @return whether a condition in the filter for an element is on a member of it
         */
        private boolean namesMembers()
        {
            return path == null ? members.stream().anyMatch(Node::namesMembers) : path.length > 0;
        }

        private boolean isInRange(String range, Object document, Key key, int maxLength)
        {
            if (path == null)
                return RandomMatcherTest.isInRange(range, key.order, ((Key) literals.get(0)).order, maxLength);
            Object value = valueAt(document, key);
            return value != null && RandomMatcherTest.isInRange(range, value, literals.get(0), maxLength);
        }

        /**
         * @return the value at the path, or {@code null} when it is missing
         */
        private Object valueAt(Object document, Key key)
        {
            if (path == null)
                return key;
            Object value = document;
            for (String segment : path)
            {
                if (value instanceof Map)
                    value = ((Map<?, ?>) value).get(segment);
                else if (value instanceof List && segment.matches("0|[1-9][0-9]*")
                         && new BigInteger(segment).intValueExact() < ((List<?>) value).size())
                    value = ((List<?>) value).get(Integer.parseInt(segment));
                else
                    return null;
            }
            return value;
        }

        /**
         * Without the negation that is part of the operator.
         */
        private boolean isSatisfied(Object value, int maxLength)
        {
            if (operator.equals("$exists"))
                return (value != null) == (Boolean) literals.get(0);
            if (operator.equals("$null"))
                return (value == Null.NULL) == (Boolean) literals.get(0);
            if (operator.equals("$hasValue"))
                return hasValue(value) == (Boolean) literals.get(0);
            if (value == null)
                return false;
            if (value instanceof Key)
            {
                // equality of the bytes, with an equality or a list
                for (Object literal : literals)
                {
                    byte[] bytes = ((Key) literal).bytes;
                    if (bytes.length > 0 && Arrays.equals(bytes, ((Key) value).bytes))
                        return true;
                }
                return false;
            }
            switch (operator)
            {
                case "$eq":
                case "$ne":
                case "$in":
                case "$nin":
                    for (Object literal : literals)
                    {
                        if (isEqual(value, literal, maxLength) || path.length > 0 && isScalar(literal) && hasElement(value, literal, maxLength))
                            return true;
                    }
                    return false;
                case "$all":
                    for (Object literal : literals)
                    {
                        if (!hasElement(value, literal, maxLength)
                            && !(isScalar(literal) && isEqual(value, literal, maxLength)))
                            return false;
                    }
                    return true;
                case "$like":
                    return hasText(value, text -> isLike(text, ((String) literals.get(0)).codePoints().toArray()));
                case "$fuzzy":
                    return hasText(value, text -> isNear(text, ((String) literals.get(0)).codePoints().toArray()));
                case "$regexp":
                    return hasText(value, text -> Pattern.compile((String) literals.get(0), Pattern.DOTALL).matcher(new String(text, 0, text.length)).matches());
                case "$elemMatch":
                    if (literals.get(0).equals("$eq"))
                        return hasElement(value, literals.get(1), maxLength);
                    return value instanceof List && ((List<?>) value).stream().anyMatch(element -> RandomMatcherTest.isInRange((String) literals.get(0), element, literals.get(1), maxLength));
                case "$size":
                    if (!(value instanceof List))
                        return false;
                    int order = Long.compare(((List<?>) value).size(), (Long) literals.get(0));
                    if (literals.size() == 1)
                        return order == 0;
                    String bound = (String) literals.get(1);
                    return order == 0 ? bound.endsWith("e") : order > 0 == bound.startsWith("$g");
                default:
                    throw new AssertionError(operator);
            }
        }

        private static boolean hasValue(Object value)
        {
            if (value instanceof Map)
                return ((Map<?, ?>) value).values().stream().anyMatch(Node::hasValue);
            if (value instanceof List)
                return ((List<?>) value).stream().anyMatch(Node::hasValue);
            return value != null && value != Null.NULL;
        }

        private boolean hasText(Object value, Predicate<int[]> test)
        {
            // an element that is an array isn't looked into
            List<?> texts = value instanceof List && path.length > 0 ? (List<?>) value : List.of(value);
            return texts.stream().anyMatch(text -> text instanceof String && test.test(((String) text).codePoints().toArray()));
        }

        /** By the definition, one character of the pattern after the other. */
        private static boolean isLike(int[] text, int[] pattern)
        {
            if (pattern.length == 0)
                return text.length == 0;
            int[] rest = Arrays.copyOfRange(pattern, 1, pattern.length);
            if (pattern[0] == '%')
                return isLike(text, rest) || text.length > 0 && isLike(Arrays.copyOfRange(text, 1, text.length), pattern);
            return text.length > 0 && (pattern[0] == '_' || pattern[0] == text[0]) && isLike(Arrays.copyOfRange(text, 1, text.length), rest);
        }

        private static boolean isNear(int[] text, int[] word)
        {
            int edits = word.length < 3 ? 0 : word.length < 6 ? 1 : 2;
            return text.length > 0 && text[0] == word[0] && edits(text, word) <= edits;
        }

        /** The table of the edits between all the starts of the two. */
        private static int edits(int[] left, int[] right)
        {
            int[][] edits = new int[left.length + 1][right.length + 1];
            for (int i = 0; i <= left.length; i++)
            {
                for (int j = 0; j <= right.length; j++)
                {
                    if (i == 0 || j == 0)
                    {
                        edits[i][j] = i + j;
                        continue;
                    }
                    int change = left[i - 1] == right[j - 1] ? 0 : 1;
                    edits[i][j] = Math.min(edits[i - 1][j - 1] + change, 1 + Math.min(edits[i - 1][j], edits[i][j - 1]));
                    if (i > 1 && j > 1 && left[i - 1] == right[j - 2] && left[i - 2] == right[j - 1])
                        edits[i][j] = Math.min(edits[i][j], 1 + edits[i - 2][j - 2]);
                }
            }
            return edits[left.length][right.length];
        }
    }
}
