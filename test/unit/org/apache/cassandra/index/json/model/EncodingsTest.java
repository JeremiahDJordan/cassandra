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

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

import com.google.common.base.Strings;
import org.junit.Test;

import org.apache.cassandra.utils.Hex;
import org.apache.lucene.util.NumericUtils;

import static org.apache.cassandra.index.json.model.TypedValueEncoderTest.assertHex;
import static org.apache.cassandra.index.json.model.TypedValueEncoderTest.concat;
import static org.apache.cassandra.index.json.model.TypedValueEncoderTest.utf8;
import static org.apache.cassandra.index.json.model.TypedValueEncoderTest.value;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class EncodingsTest
{
    private static final int SORT_KEY_BYTES = 256;

    @Test
    public void testPublishedBytes()
    {
        assertHex(sortKey("5"), "20c014000000000000");
        assertHex(sortKey("9223372036854775807"), "20c3dfffffffffffffffffffffffffffff");
        assertHex(sortKey("9223372036854775808"), "20c3e0000000000000");
        assertHex(sortKey("-5"), "203febffffffffffff");
        assertHex(sortKey("-9007199254740993"), "203cbffffffffffffe7fdfffffffffffff");
        assertHex(sortKey("-9223372036854775808"), "203c1fffffffffffff0000000000000000");
    }

    @Test
    public void testSortKeyOfEveryKind()
    {
        assertHex(Encodings.sortKey(null, SORT_KEY_BYTES), "10");
        assertHex(sortKey("null"), "18");
        assertHex(sortKey("1e400"), "20ffffffffffffffff");
        assertHex(sortKey("-1e400"), "20ffffffffffffffff");
        assertHex(sortKey("\"\""), "28");
        assertHex(sortKey("\"a\u20ac\""), "2861e282ac");
        assertHex(sortKey("\"01234567-89ab-cdef-0123-456789abcdef\""),
                  "28" + Hex.bytesToHex(utf8("01234567-89ab-cdef-0123-456789abcdef")));
        assertHex(sortKey("{}"), "30");
        assertHex(sortKey("{\"a\":1}"), "30");
        assertHex(sortKey("{\"$binary\":\"QQ==\"}"), "30");
        assertHex(sortKey("[]"), "38");
        assertHex(sortKey("[1]"), "38");
        assertHex(sortKey("{\"$uuid\":\"01234567-89AB-cdef-0123-456789abcdef\"}"), "3cc0123456789abdef0123456789abcdef");
        assertHex(sortKey("{\"$uuid\":\"50554d6e-29bb-11e5-b345-feff819cdc9f\"}"), "3c11e529bb50554d6eb345feff819cdc9f");
        assertHex(sortKey("{\"$objectId\":\"8123456789ABCDEF01234567\"}"), "3e8123456789abcdef01234567");
        assertHex(sortKey("false"), "4000");
        assertHex(sortKey("true"), "4001");
        assertHex(sortKey("{\"$date\":-1}"), "487fffffffffffffff");

        // without a parsed value
        assertHex(Encodings.numberSortKey(null), "20ffffffffffffffff");
        assertHex(Encodings.numberSortKey(5L), "20c014000000000000");
        assertHex(Encodings.stringSortKey("a\u20ac", 3), "2861e282");
        assertHex(Encodings.stringSortKey(Hex.hexToBytes("61c080"), 3), "2861c080");
        assertHex(Encodings.stringSortKey(Hex.hexToBytes("61c080"), 2), "2861c0");
        assertHex(Encodings.booleanSortKey(false), "4000");
        assertHex(Encodings.booleanSortKey(true), "4001");
        assertHex(Encodings.dateSortKey(-1), "487fffffffffffffff");
    }

    @Test
    public void testOrderOfSortKeys()
    {
        // two values on one line have the same key
        String[][] ordered = { { "null" },
                               { "-1e308" }, { "-9223372036854775809", "-9223372036854775808" },
                               { "-9223372036854775807" }, { "-9007199254740993" }, { "-9007199254740992" },
                               { "-9007199254740991" }, { "-0.1" }, { "0", "-0.0", "1e-400" }, { "4.9e-324" },
                               { "1", "1.0" }, { "1.5" }, { "9007199254740991" }, { "9007199254740992" },
                               { "9007199254740993" }, { "9223372036854775806" }, { "9223372036854775807" },
                               { "9223372036854775808" }, { "1.7976931348623157e308" }, { "1e400", "-1e400" },
                               { "\"\"" }, { "\"\\u0000\"" }, { "\"A\"" }, { "\"a\"" },
                               { "\"a\\u0000\"" }, { "\"ab\"" },
                               { "\"\u00e9\"" }, { "\"\uffff\"" }, { "\"\ud83d\ude00\"" },
                               { "{}", "{\"a\":1}", "{\"$binary\":\"\"}" }, { "[]", "[1]" },
                               { "{\"$uuid\":\"f0554d6e-29bb-11e5-b345-feff819cdc9f\"}" },
                               { "{\"$uuid\":\"00554d6e-29bc-11e5-b345-feff819cdc9f\"}" },
                               { "{\"$uuid\":\"00000000-0000-4000-8000-000000000000\"}" },
                               { "{\"$uuid\":\"01234567-89ab-cdef-0123-456789abcdef\"}",
                                 "{\"$uuid\":\"01234567-89AB-CDEF-0123-456789ABCDEF\"}" },
                               { "{\"$uuid\":\"01234567-89ab-cdef-8123-456789abcdef\"}" },
                               { "{\"$uuid\":\"81234567-89ab-cdef-0123-456789abcdef\"}" },
                               { "{\"$uuid\":\"81234567-89ab-cdef-8123-456789abcdef\"}" },
                               { "{\"$objectId\":\"0123456789abcdef01234567\"}" },
                               { "{\"$objectId\":\"8123456789abcdef01234567\"}", "{\"$objectId\":\"8123456789ABCDEF01234567\"}" },
                               { "false" }, { "true" },
                               { "{\"$date\":-1}" }, { "{\"$date\":0}" }, { "{\"$date\":1}", "{\"$date\":1.0}" } };
        byte[] previous = Encodings.sortKey(null, SORT_KEY_BYTES);
        for (String[] equal : ordered)
        {
            byte[] key = sortKey(equal[0]);
            assertThat(Arrays.compareUnsigned(previous, key)).as(equal[0]).isNegative();
            for (String text : equal)
                assertThat(sortKey(text)).as(text).isEqualTo(key);
            previous = key;
        }
    }

    @Test
    public void testSortKeyOfNumberIsReversible()
    {
        for (Number number : NumbersTest.numbers(5_000))
        {
            byte[] key = NumbersTest.sortKey(number);
            ByteBuffer bytes = ByteBuffer.wrap(key, 1, key.length - 1);
            double floor = NumericUtils.sortableLongToDouble(bytes.getLong() ^ Long.MIN_VALUE);
            Number decoded = bytes.hasRemaining() ? (Number) (bytes.getLong() ^ Long.MIN_VALUE)
                                                  : Numbers.canonical(floor);
            assertThat(decoded).isEqualTo(number);
            assertThat(new BigDecimal(floor)).isLessThanOrEqualTo(NumbersTest.exact(number));
        }
    }

    @Test
    public void testSortKeyOfLongString()
    {
        String string = Strings.repeat("a", 15) + '\u20ac';
        JsonValue value = value('"' + string + '"');
        for (int max = 14; max <= 20; max++)
        {
            byte[] expected = Arrays.copyOf(utf8(string), Math.min(max, 18));
            assertThat(Encodings.sortKey(value, max))
            .isEqualTo(concat(new byte[]{ 0x28 }, expected));
        }
    }

    /**
     * Written as the library of the platform does, and cut at any byte.
     */
    @Test
    public void testRandomStrings()
    {
        Random random = new Random(1);
        for (int i = 0; i < 2_000; i++)
        {
            String string = randomString(random, random.nextInt(12));
            byte[] utf8 = string.getBytes(StandardCharsets.UTF_8);
            assertThat(Utf8.length(string, Integer.MAX_VALUE)).as(string).isEqualTo(utf8.length);
            for (int max = 0; max <= utf8.length + 1; max++)
                assertThat(Encodings.stringSortKey(string, max)).as(string)
                                                                .isEqualTo(concat(new byte[]{ 0x28 }, Arrays.copyOf(utf8, Math.min(max, utf8.length))));
        }
    }

    @Test
    public void testLoneSurrogateIsRefused()
    {
        for (String string : List.of("\ud800", "a\ud800", "\ud800a", "\udc00", "\udc00\ud800",
                                     "a".repeat(1_000) + "\ud800"))
            assertThatThrownBy(() -> Encodings.stringSortKey(string, Integer.MAX_VALUE))
            .isInstanceOf(IllegalArgumentException.class);
    }

    private static String randomString(Random random, int length)
    {
        int[] limits = { 0x80, 0x800, 0x10000, Character.MAX_CODE_POINT + 1 };
        StringBuilder string = new StringBuilder();
        while (string.length() < length)
        {
            int codePoint = random.nextInt(limits[random.nextInt(limits.length)]);
            if (codePoint < Character.MIN_SURROGATE || codePoint > Character.MAX_SURROGATE)
                string.appendCodePoint(codePoint);
        }
        return string.toString();
    }

    private static byte[] sortKey(String json)
    {
        return Encodings.sortKey(value(json), SORT_KEY_BYTES);
    }
}
