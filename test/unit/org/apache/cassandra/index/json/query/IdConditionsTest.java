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

import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;

import com.google.common.base.Strings;
import com.google.common.net.InetAddresses;
import org.junit.Test;

import com.fasterxml.jackson.core.io.JsonStringEncoder;
import org.apache.cassandra.cql3.FieldIdentifier;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.ByteType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.DateRangeType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.InetAddressType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.PointType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.ShortType;
import org.apache.cassandra.db.marshal.SimpleDateType;
import org.apache.cassandra.db.marshal.TimeType;
import org.apache.cassandra.db.marshal.TimeUUIDType;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.text.Texts;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class IdConditionsTest
{
    private static final int MAX_NUMBER_LENGTH = 100;
    private static final String ID = "5b6962dd-3f90-4c93-8f61-eabfa4a803e2";
    private static final String TIME_ID = "50554d6e-29bb-11e5-b345-feff819cdc9f";

    private static final AbstractType<?> TUPLE = new TupleType(List.of(Int32Type.instance, UTF8Type.instance));
    private static final AbstractType<?> LIST = ListType.getInstance(Int32Type.instance, false);
    private static final AbstractType<?> SET = SetType.getInstance(Int32Type.instance, false);
    private static final AbstractType<?> MAP = MapType.getInstance(UTF8Type.instance, FloatType.instance, false);
    private static final AbstractType<?> UDT = new UserType("ks", UTF8Type.instance.decompose("t"),
                                                            List.of(FieldIdentifier.forUnquoted("a"),
                                                                    FieldIdentifier.forQuoted("B(")),
                                                            List.of(Int32Type.instance, UUIDType.instance), false);

    @Test
    public void testText() throws Exception
    {
        assertKey(UTF8Type.instance, "\"a\"", "61");
        assertKey(UTF8Type.instance, "\"\\u20ac\\u0000\\ud83d\\ude00\"", "e282ac00f09f9880");
        assertKey(UTF8Type.instance, "\"now()\"", "6e6f772829");
        assertKey(AsciiType.instance, "\"\\u007f\"", "7f");
        assertNoKey(AsciiType.instance, "\"\\u0080\"", "\"\\u20ac\"");
        for (AbstractType<?> type : List.of(UTF8Type.instance, AsciiType.instance))
            assertNoKey(type, "1", "true", "{\"$date\":1}", "{\"$uuid\":\"" + ID + "\"}",
                        "{\"$objectId\":\"0123456789abcdef01234567\"}", "[\"a\"]", "{\"a\":1}");
    }

    @Test
    public void testIntegers() throws Exception
    {
        assertIntegers(ByteType.instance, Byte.MIN_VALUE, Byte.MAX_VALUE);
        assertIntegers(ShortType.instance, Short.MIN_VALUE, Short.MAX_VALUE);
        assertIntegers(Int32Type.instance, Integer.MIN_VALUE, Integer.MAX_VALUE);
        assertIntegers(LongType.instance, Long.MIN_VALUE, Long.MAX_VALUE);
        assertKey(LongType.instance, "9007199254740993.0", "0020000000000001");
        // the nearest double of each is an integer in the range
        assertNoKey(LongType.instance, "9007199254740992.5", "-9223372036854775808.5", "9223372036854775807.5");
    }

    private static void assertIntegers(AbstractType<?> type, long min, long max) throws Exception
    {
        assertThat(key(type, Long.toString(min))).isEqualTo(type.fromString(Long.toString(min)));
        assertThat(key(type, Long.toString(max))).isEqualTo(type.fromString(Long.toString(max)));
        for (String zero : List.of("0", "-0", "0.00", "-0e5", "0e-99999999999", "0e99999999999"))
            assertThat(key(type, zero)).as(zero).isEqualTo(type.fromString("0"));
        for (String hundred : List.of("100", "1e2", "100.0", "0.01E+4", "1000e-1"))
            assertThat(key(type, hundred)).as(hundred).isEqualTo(type.fromString("100"));
        assertNoKey(type, BigInteger.valueOf(min).subtract(BigInteger.ONE).toString(),
                    BigInteger.valueOf(max).add(BigInteger.ONE).toString(),
                    "1.5", "1.00000000000000000000000001", "0.99999999999999999999999999", "1e-400", "1e300",
                    "\"1\"", "true", "{\"$date\":1}");
    }

    @Test
    public void testFloat() throws Exception
    {
        AbstractType<?> type = FloatType.instance;
        assertKey(type, "0.1", "3dcccccd");
        assertKey(type, "1", "3f800000");
        assertKey(type, "0", "00000000");
        assertKey(type, "-0.0", "80000000");
        assertKey(type, "3.4028235e38", "7f7fffff");
        assertKey(type, "1e-46", "00000000");
        // the nearest float of the nearest double is 1
        assertKey(type, "1.00000005960464477540", "3f800001");
        assertNoKey(type, "1e39", "-1e39", "3.4028236e38", "\"0.1\"", "\"NaN\"");
        assertThat(bound(type, "0.1").number()).isEqualTo(0.10000000149011612);
        assertThat(bound(type, "16777217").number()).isEqualTo(16777216L);
        assertThat(bound(type, "-0.0").number()).isEqualTo(0L);
        assertNoBound(type, "1e39", "Not a value of the partition key, of type float");
        assertThat(value(type, FloatType.instance.decompose(0.1f)).number()).isEqualTo(0.10000000149011612);
        for (float key : new float[]{ Float.NaN, Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY })
            assertThat(value(type, FloatType.instance.decompose(key)).number()).isNull();
    }

    @Test
    public void testDouble() throws Exception
    {
        AbstractType<?> type = DoubleType.instance;
        assertKey(type, "0.1", "3fb999999999999a");
        assertKey(type, "9007199254740993", "4340000000000000");
        assertKey(type, "-0", "8000000000000000");
        assertKey(type, "1e-400", "0000000000000000");
        assertNoKey(type, "\"1\"", "{\"$date\":1}");
        assertThat(bound(type, "9007199254740993").number()).isEqualTo(9007199254740992L);
        assertThat(bound(type, "0.1").number()).isEqualTo(0.1);
        assertThat(value(type, DoubleType.instance.decompose(-0.0)).number()).isEqualTo(0L);
        assertThat(value(type, DoubleType.instance.decompose(Double.NaN)).number()).isNull();
    }

    @Test
    public void testVarint() throws Exception
    {
        AbstractType<?> type = IntegerType.instance;
        assertKey(type, "-0", "00");
        assertKey(type, "128", "0080");
        assertKey(type, "-9223372036854775809", "ff7fffffffffffffff");
        assertNoKey(type, "1.0", "1e2", "1E2", "0.5", "\"1\"");
        assertThat(bound(type, "9223372036854775807").number()).isEqualTo(Long.MAX_VALUE);
        assertThat(bound(type, "100000000000000000000").number()).isEqualTo(1e20);

        String longest = Strings.repeat("9", MAX_NUMBER_LENGTH);
        assertThat(key(type, longest)).isEqualTo(IntegerType.instance.decompose(new BigInteger(longest)));
        assertThat(value(type, key(type, longest)).number()).isEqualTo(1e100);
        assertThat(value(type, IntegerType.instance.decompose(new BigInteger(longest).negate())).number()).isNull();
        for (BigInteger key : List.of(new BigInteger(longest).add(BigInteger.ONE), BigInteger.ONE.shiftLeft(500_000)))
            assertThat(value(type, IntegerType.instance.decompose(key)).number()).isNull();
    }

    @Test
    public void testDecimal() throws Exception
    {
        AbstractType<?> type = DecimalType.instance;
        assertKey(type, "1.1", "000000010b");
        assertKey(type, "1.10", "000000026e");
        assertKey(type, "1e2", "fffffffe01");
        assertKey(type, "-0.0", "0000000100");
        // the scale of the second one does not fit
        assertNoKey(type, "\"1.1\"", "1e-99999999999");
        assertThat(bound(type, "1.10").number()).isEqualTo(1.1);

        assertThat(value(type, decimal("1E+3")).number()).isEqualTo(1000L);
        assertThat(value(type, decimal("1E-2147483647")).number()).isEqualTo(0L);
        assertThat(value(type, decimal("1E+400")).number()).isNull();
        assertThat(value(type, decimal("0." + Strings.repeat("1", 98))).number()).isEqualTo(0.1111111111111111);
        assertThat(value(type, decimal("0." + Strings.repeat("1", 99))).number()).isNull();
        // a literal of 100 characters, of which the key has a longer text
        String literal = Strings.repeat("1", 96) + "e-99";
        assertThat(literal).hasSize(MAX_NUMBER_LENGTH);
        assertThat(value(type, key(type, literal)).number()).isNull();
        assertThat(bound(type, literal).number()).isEqualTo(1.1111111111111112e-4);
    }

    private static ByteBuffer decimal(String text)
    {
        return DecimalType.instance.decompose(new BigDecimal(text));
    }

    @Test
    public void testBoolean() throws Exception
    {
        assertKey(BooleanType.instance, "true", "01");
        assertKey(BooleanType.instance, "false", "00");
        assertNoKey(BooleanType.instance, "\"true\"", "1", "0");
        assertThat(bound(BooleanType.instance, "true").bool()).isTrue();
        assertThat(value(BooleanType.instance, BooleanType.instance.decompose(false)).bool()).isFalse();
    }

    @Test
    public void testTimestamp() throws Exception
    {
        AbstractType<?> type = TimestampType.instance;
        assertKey(type, "{\"$date\":-1}", "ffffffffffffffff");
        assertKey(type, "{\"$date\":" + Long.MAX_VALUE + '}', "7fffffffffffffff");
        assertKey(type, "{\"$date\":" + Long.MIN_VALUE + '}', "8000000000000000");
        assertNoKey(type, "1", "\"2026-12-22\"", "\"now\"", "\"\"");
        assertThat(bound(type, "{\"$date\":-5}").millis()).isEqualTo(-5);
    }

    @Test
    public void testUuid() throws Exception
    {
        for (AbstractType<?> type : List.of(UUIDType.instance, TimeUUIDType.instance))
        {
            String hex = TIME_ID.replace("-", "");
            assertKey(type, '"' + TIME_ID + '"', hex);
            assertKey(type, "{\"$uuid\":\"" + TIME_ID + "\"}", hex);
            assertKey(type, "{\"$uuid\":\"" + TIME_ID.toUpperCase() + "\"}", hex);
            assertKey(type, '"' + TIME_ID.toUpperCase() + '"', hex);
            assertNoKey(type, '"' + hex + '"', "\"50554d6e-29bb\"", "\"now()\"", "\"0x" + hex + '"', "1",
                        "{\"$objectId\":\"0123456789abcdef01234567\"}");
        }
        assertKey(UUIDType.instance, "{\"$uuid\":\"" + ID + "\"}", ID.replace("-", ""));
        assertNoKey(TimeUUIDType.instance, '"' + ID + '"', "{\"$uuid\":\"" + ID + "\"}");
    }

    @Test
    public void testQuotedTypes() throws Exception
    {
        assertKey(SimpleDateType.instance, "\"1970-01-02\"", "80000001");
        assertKey(SimpleDateType.instance, "\"2147483648\"", "80000000");
        assertNoKey(SimpleDateType.instance, "\"1970-02-30\"", "\"'1970-01-02'\"", "\"now\"",
                    "\"\"", "{\"$date\":0}", "1");
        assertKey(TimeType.instance, "\"00:00:00.000000001\"", "0000000000000001");
        assertNoKey(TimeType.instance, "\"24:00:00\"", "\"\"", "1");
        assertKey(InetAddressType.instance, "\"127.0.0.1\"", "7f000001");
        assertKey(InetAddressType.instance, "\"::1\"", "00000000000000000000000000000001");
        // a name is not looked up
        assertNoKey(InetAddressType.instance, "\"localhost\"", "\"127.0.0.256\"", "\"'127.0.0.1'\"", "1");
    }

    @Test
    public void testCqlConstants() throws Exception
    {
        assertKey(BytesType.instance, "\"0xcafe\"", "cafe");
        assertKey(BytesType.instance, "\" 0XCAFE\\n\"", "cafe");
        assertNoKey(BytesType.instance, "\"cafe\"", "\"0xcaf\"", "\"'cafe'\"", "\"\"", "1", "\"0xca 0xfe\"",
                    "\"0xca, 0xfe\"", "\"0xcag\"", "\"0xcaIF\"", "\"0xca WHERE\"", "\"0xca-1\"",
                    "\"0xca.1\"", "\"0xca:0xfe\"", "\"0xca)\"");
        assertKey(TUPLE, "\"(1, 'a')\"", "00000004000000010000000161");
        assertKey(TUPLE, "\"(-1, 'it''s (\\\"\\u20ac')\"", "00000004ffffffff0000000a69742773202822e282ac");
        assertKey(TUPLE, "\"(1, '''')\"", "00000004000000010000000127");
        assertKey(LIST, "\"[1, 2]\"", "00000002" + "0000000400000001" + "0000000400000002");
        assertKey(LIST, "\"[]\"", "00000000");
        // in the order of the type, each once
        assertKey(SET, "\"{2, 1, 2}\"", "00000002" + "0000000400000001" + "0000000400000002");
        assertKey(MAP, "\"{'a': 1e+2}\"", "00000001" + "0000000161" + "0000000442c80000");
        assertKey(MAP, "\"{'null': NaN}\"", "00000001" + "000000046e756c6c" + "000000047fc00000");
        assertKey(UDT, "\"{a: 1, \\\"B(\\\": " + ID + "}\"", "0000000400000001" + "00000010" + ID.replace("-", ""));
        assertNoKey(TUPLE, "\"(1, 'a'\"", "\"(1, 'a) \"", "\"(1, 'a', 2)\"", "\"('a', 1)\"", "\"(1, 'a') x\"",
                    "\"(1, 'a')(2)\"", "\"1, 'a'\"", "[1,\"a\"]", "\"(1, 'a') 'b'\"");
        assertNoKey(LIST, "\"[1] 'b'\"", "\"[1], 2\"", "\"[1] : 2\"", "\"[1]]\"", "\"[1)\"",
                    "\"[1 2]\"", "\"[1 'b']\"", "\"[1,]\"", "[1,2]",
                    "\"['a']\"", "\"]1[\"");
        assertNoKey(UDT, "\"{c: 1}\"", "{\"a\":1}");
    }

    /**
     * The check itself, because the parser refuses many of these for another reason.
     */
    @Test
    public void testOnlyConstantsInCql()
    {
        AbstractType<?> uuid = new TupleType(List.of(UUIDType.instance));
        assertNotConstant(uuid, "(uuid())", "(uuid/**/())", "(uuid--\n())", "(Uuid\t\n())", "(system.uuid ())",
                          "(\"uuid\"())", "(null)", "(NULL)", "(?)", "(:a)", "(cast(" + ID + " as uuid))",
                          "((uuid)" + ID + ')', "(" + ID + " null)", "()");
        assertConstant(uuid, '(' + ID + ')', "(\t( " + ID + ")\n) ");

        assertNotConstant(BytesType.instance, "intAsBlob(1)", "?", ":a", "null", "(blob)0xca", "(blob) 0xca",
                          "CAST(0xca AS blob)",
                          "((blob)0xca)", "('some.class.Name')0xca", "0xca 'x'", "'a'", "0xca 0xfe", "0xca, 0xfe",
                          "0xcaIF", "0xca WHERE", "0xca;", "0xca--", "0xca/**/", "cafe", "", " ");
        assertConstant(BytesType.instance, "0xcafe", "0x", " 0XCAFE\n", "(0xcafe)");

        AbstractType<?> timestamp = new TupleType(List.of(TimestampType.instance));
        assertNotConstant(timestamp, "((timestamp)'0')", "((timestamp)0)", "('0' '0')", "('0''0')");
        AbstractType<?> texts = ListType.getInstance(UTF8Type.instance, false);
        assertNotConstant(texts, "[(text)'a']", "[('some.class.Name')'a']", "['a' 'b']", "['a'] 'b'", "['a']['b']",
                          "['a'](2)", "'a'", "['a", "['a'']", "[$$a$$]", "['a' || 'b']", "[,'a']", "['a',]", "{'a'}");
        assertConstant(texts, "['now()', '?', '-- ''a''', '']", "[]", "[('a')]");

        assertNotConstant(LIST, "[1 + 1]", "[1+1]", "[1 - 1]", "[2 * 2]", "[2/2]", "[5%3]", "[-(1)]", "[- 1]",
                          "[--1\n1]",
                          "[(int)1]", "[(int) -1]", "[cast(1 as int)]", "[token(1)]", "[1 /* 2 */]", "[1]]", "[1)",
                          "[\u00a01]", "(1, 2)");
        assertNotConstant(LIST, "[1--x\n]");
        assertNotConstant(TUPLE, "(1, 'a', 2)", "[1, 'a']", "{1, 'a'}");
        assertNotConstant(MAP, "{'a': :a}", "{:a: 1}", "{:a}", "{'a'}", "{'a': null}", "{null: 1}", "{'a': 1, 'b'}");
        assertNotConstant(UDT, "{a: :b}", "{a: null}", "{A(: 1}", "{\"A\": 1}", "{'a': 1}", "{a}", "{: 1}",
                          "{\"a: 1}", "{c: 1}");
        assertConstant(UDT, "{a: 1}", "{ A : -1 , \"B(\" : " + ID + "}", "{\"a\":1}", "(1, " + ID + ')');
    }

    private static void assertConstant(AbstractType<?> type, String... texts)
    {
        for (String text : texts)
        {
            assertThat(CqlConstants.isConstant(type, text)).as(text).isTrue();
            assertThat(CqlConstants.parse(type, text)).as(text).isNotNull();
        }
    }

    private static void assertNotConstant(AbstractType<?> type, String... texts)
    {
        for (String text : texts)
        {
            assertThat(CqlConstants.isConstant(type, text)).as(text).isFalse();
            assertThatThrownBy(() -> CqlConstants.parse(type, text)).as(text)
                                                                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    /**
     * CQL reads the others with the clock, the time zone or the locale of the node.
     */
    @Test
    public void testTimestampsInOtherTypes() throws Exception
    {
        long millis = Instant.parse("2026-12-22T10:00:00Z").toEpochMilli();
        String[] accepted = { Long.toString(millis), "'" + millis + "'", "'2026-12-22T10:00:00.000Z'",
                              "'2026-12-22 10:00Z'", "'2026-12-22 10:00:00 Z'", "'2026-12-22T12:00:00+02'",
                              "'2026-12-22 04:30-0530'", "'2026-12-22 04:30:00.0 -05:30'" };
        String[] refused = { "'now'", "'NOW'", "'2026-12-22'", "'2026-12-22Z'", "'2026-12-22 10:00'",
                             "'2026-12-22T10:00:00.000'",
                             "'2026-12-22 10:00 CET'", "'2026-12-22 10:00 UTC'", "'2026-12-22 10:00 Europe/Paris'",
                             "'2026-12-22 10:00 Central European Time'", "'2026-12-22T10:00Z[Europe/Paris]'",
                             "'2026-12-22T10:00z'",
                             "'\uff12026-12-22T10:00Z'", "''", "' " + millis + "'" };
        Map<String, AbstractType<?>> types = typesWith(TimestampType.instance);
        for (Map.Entry<String, AbstractType<?>> type : types.entrySet())
        {
            ByteBuffer key = key(type.getValue(), json(type.getKey().replace("$", Long.toString(millis))));
            for (String constant : accepted)
                assertThat(key(type.getValue(), json(type.getKey().replace("$", constant)))).as(constant)
                                                                                            .isEqualTo(key);
            for (String constant : refused)
                assertNoKey(type.getValue(), json(type.getKey().replace("$", constant)));
        }
        assertKey(types.get("($)"), json("(-1)"), "00000008ffffffffffffffff");
    }

    @Test
    public void testAddresses() throws Exception
    {
        String[][] accepted = { { "127.0.0.1", "7f000001" }, { "0.0.0.0", "00000000" },
                                { "255.255.255.255", "ffffffff" }, { "::", Strings.repeat("00", 16) },
                                { "2001:DB8::1", "20010db8000000000000000000000001" },
                                { "1:2:3:4:5:6:7::", "00010002000300040005000600070000" },
                                { "::ffff:1.2.3.4", "01020304" }, { "::ffff:102:304", "01020304" },
                                { "64:ff9b::1.2.3.4", "0064ff9b000000000000000001020304" } };
        // the JDK would look up most of them
        String[] refused = { "localhost", "ip6-localhost", "example.com", "a", "cafe", "1", "127.1", "1.2.3",
                             "1.2.3.4.5",
                             "256.0.0.1", "010.0.0.1", "1.2.3.4.", ".1.2.3.4", "0x7f.0.0.1", "2130706433",
                             "\uff11.1.1.1", "1.1.1.\u0663", "::\uff11", "fe80::1%eth0", "fe80::1%1", "fe80::1%",
                             "[::1]",
                             ":", ":::", "1::2::3", "1:2:3:4:5:6:7:8:9", "12345::", "::g", "::1/64", "1.2.3.4:80",
                             " 127.0.0.1", "127.0.0.1 ", "127.0.0.1\u0000" };
        for (String[] address : accepted)
        {
            assertKey(InetAddressType.instance, json(address[0]), address[1]);
            for (Map.Entry<String, AbstractType<?>> type : typesWith(InetAddressType.instance).entrySet())
            {
                String literal = json(type.getKey().replace("$", "'" + address[0] + "'"));
                assertThat(BytesType.instance.getString(key(type.getValue(), literal))).contains(address[1]);
            }
        }
        for (String address : refused)
        {
            assertThat(Addresses.parse(address)).as(address).isNull();
            assertNoKey(InetAddressType.instance, json(address));
            for (Map.Entry<String, AbstractType<?>> type : typesWith(InetAddressType.instance).entrySet())
                assertNoKey(type.getValue(), json(type.getKey().replace("$", "'" + address + "'")));
        }
        Random random = new Random(0);
        for (int i = 0; i < 5_000; i++)
        {
            byte[] address = new byte[random.nextBoolean() ? 4 : 16];
            // with groups of zeros
            for (int j = 0; j < address.length; j += 2)
            {
                if (random.nextBoolean())
                    address[j + random.nextInt(2)] = (byte) random.nextInt();
            }
            String text = InetAddress.getByAddress(address).getHostAddress();
            assertThat(Addresses.parse(text)).as(text).isEqualTo(address);
            String shortest = InetAddresses.toAddrString(InetAddress.getByAddress(address));
            assertThat(Addresses.parse(shortest)).as(shortest).isEqualTo(address);
        }
    }

    /**
     * @return types with the component in every kind of place, by the constant of a value, with $ for the component
     */
    private static Map<String, AbstractType<?>> typesWith(AbstractType<?> component)
    {
        AbstractType<?> tuple = new TupleType(List.of(component));
        AbstractType<?> udt = new UserType("ks", UTF8Type.instance.decompose("u"),
                                           List.of(FieldIdentifier.forUnquoted("a"), FieldIdentifier.forQuoted("A")),
                                           List.of(UTF8Type.instance, component), false);
        return Map.of("($)", tuple,
                      "(($))", tuple,
                      "[$, $]", ListType.getInstance(component, false),
                      "{$}", SetType.getInstance(component, false),
                      "{$: 'now'}", MapType.getInstance(component, UTF8Type.instance, false),
                      "{'now': ($)}", MapType.getInstance(UTF8Type.instance, tuple, false),
                      "{\"A\": $, a: 'now'}", udt,
                      "('now', $)", udt,
                      "[{\"A\": $}]", ListType.getInstance(udt, false));
    }

    /**
     * These types read a text that is not in brackets as the texts of their components.
     */
    @Test
    public void testTextOfATypeWithComponents()
    {
        AbstractType<?> tuple = new TupleType(List.of(InetAddressType.instance));
        AbstractType<?> nested = new TupleType(List.of(tuple));
        AbstractType<?> composite = CompositeType.getInstance(InetAddressType.instance);
        for (String text : List.of("'localhost'", "true", "1", "1.5", "1y", ID))
        {
            assertNotConstant(tuple, text);
            assertNotConstant(nested, '(' + text + ')');
            assertNotConstant(composite, text, '(' + text + ')');
        }
        assertConstant(nested, "(('::1'))");
        assertConstant(composite, "0x0004" + "7f000001" + "00");
    }

    @Test
    public void testCustomTypes() throws Exception
    {
        assertKey(PointType.instance, "\"'POINT(0 2)'\"",
                  "0101000000" + "0000000000000000" + "0000000000000040");
        assertKey(PointType.instance, "\"0x" + "0101000000" + "0000000000000000" + "0000000000000040" + '"',
                  "0101000000" + "0000000000000000" + "0000000000000040");
        assertKey(DateRangeType.instance, "\"'[2026 TO 2027]'\"",
                  BytesType.instance.getString(DateRangeType.instance.fromString("[2026 TO 2027]")));
        // not a value of the type
        for (AbstractType<?> type : List.of(PointType.instance, DateRangeType.instance))
            assertNoKey(type, "\"0xcafe\"", "\"'cafe'\"", "\"POINT(0 2)\"", "\"[2026 TO 2027]\"");
        assertNoKey(TUPLE, "\"0xcafe\"");
        assertNoKey(new TupleType(List.of(PointType.instance)), "\"(0xcafe)\"");
    }

    @Test(timeout = 60_000)
    public void testNestedConstants() throws Exception
    {
        AbstractType<?> type = Int32Type.instance;
        for (int i = 0; i < CqlConstants.MAX_NESTING; i++)
            type = ListType.getInstance(type, false);
        String open = Strings.repeat("[", CqlConstants.MAX_NESTING);
        String close = Strings.repeat("]", CqlConstants.MAX_NESTING);
        assertThat(key(type, '"' + open + "1, 2" + close + '"').remaining()).isPositive();
        assertNoKey(type, "\"(" + open + "1" + close + ")\"", "\"[" + open + "1" + close + "]\"");
        for (int nesting : new int[]{ CqlConstants.MAX_NESTING, CqlConstants.MAX_NESTING + 1, 20_000 })
        {
            assertNoKey(type, '"' + Strings.repeat("(", nesting) + '"', '"' + Strings.repeat("[", nesting) + '"');
            assertNoKey(UDT, '"' + Strings.repeat("{a:", nesting) + '"');
        }
        assertKey(MapType.getInstance(TUPLE, ListType.getInstance(UDT, false), false),
                  "\"{(1, 'a'): [{a: 1}, {a: 2}]}\"",
                  "00000001" + "0000000d" + "00000004000000010000000161" +
                  "00000024" + "00000002" + "0000000c" + "0000000400000001" + "ffffffff" +
                  "0000000c" + "0000000400000002" + "ffffffff");
    }

    @Test
    public void testLargestKey() throws Exception
    {
        AbstractType<?> type = ListType.getInstance(LongType.instance, false);
        // 4 bytes, and 12 for each element
        assertThat(key(type, "\"[" + Strings.repeat("1,", 5_459) + "1]\"").remaining()).isEqualTo(65_524);
        assertInvalid(type, "{\"_id\":\"[" + Strings.repeat("1,", 5_460) + "1]\"}",
                      "Partition key of 65536 bytes, more than 65535, at path 'filter._id'");
    }

    @Test
    public void testOrderedTypes() throws Exception
    {
        assertThat(bound(UTF8Type.instance, "\"\\u20ac\"").utf8()).isEqualTo(new byte[]{ (byte) 0xe2, (byte) 0x82, (byte) 0xac });
        // a valid bound, below every key
        assertThat(bound(UTF8Type.instance, "\"\"").utf8()).isEmpty();
        Map<AbstractType<?>, Kind> ordered = Map.ofEntries(Map.entry(UTF8Type.instance, Kind.STRING),
                                                           Map.entry(AsciiType.instance, Kind.STRING),
                                                           Map.entry(ByteType.instance, Kind.NUMBER),
                                                           Map.entry(ShortType.instance, Kind.NUMBER),
                                                           Map.entry(Int32Type.instance, Kind.NUMBER),
                                                           Map.entry(LongType.instance, Kind.NUMBER),
                                                           Map.entry(IntegerType.instance, Kind.NUMBER),
                                                           Map.entry(FloatType.instance, Kind.NUMBER),
                                                           Map.entry(DoubleType.instance, Kind.NUMBER),
                                                           Map.entry(DecimalType.instance, Kind.NUMBER),
                                                           Map.entry(BooleanType.instance, Kind.BOOLEAN),
                                                           Map.entry(TimestampType.instance, Kind.DATE));
        for (Map.Entry<AbstractType<?>, Kind> entry : ordered.entrySet())
        {
            AbstractType<?> type = entry.getKey();
            assertThat(new IdType(type, MAX_NUMBER_LENGTH).isOrdered()).isTrue();
            ByteBuffer key = type.fromString(type == BooleanType.instance ? "true" : "7");
            assertThat(value(type, key).kind()).isEqualTo(entry.getValue());
            assertThat(key.position()).isZero();
        }

        for (AbstractType<?> type : List.of(UUIDType.instance, TimeUUIDType.instance, SimpleDateType.instance,
                                            TimeType.instance, InetAddressType.instance, BytesType.instance, TUPLE,
                                            LIST, UDT))
        {
            assertThat(new IdType(type, MAX_NUMBER_LENGTH).isOrdered()).isFalse();
            assertThat(value(type, ByteBuffer.allocate(16))).isNull();
            // whatever the literal is
            assertNoBound(type, '"' + TIME_ID + '"', "Partition keys of type " + type.asCQL3Type() +
                                                     " have no order: only equality is accepted");
        }
    }

    @Test
    public void testRestriction() throws Exception
    {
        assertRestriction("{\"_id\":1}", 1);
        assertRestriction("{\"_id\":{\"$in\":[3,1,1.0,2,1e0]}}", 3, 1, 2);
        assertRestriction("{\"a\":1,\"_id\":1}", 1);
        assertRestriction("{\"a\":1,\"$and\":[{\"b\":1},{\"$and\":[{\"c\":1},{\"_id\":1}]}]}", 1);
        assertRestriction("{\"$not\":{\"_id\":{\"$ne\":1}}}", 1);
        assertRestriction("{\"$not\":{\"$or\":[{\"_id\":{\"$nin\":[1,2]}},{\"a\":1}]}}", 1, 2);
        assertRestriction("{\"$or\":[{\"_id\":1}]}", 1);
        assertRestriction("{\"$or\":[{\"_id\":1},{\"$or\":[]}]}", 1);
        // the intersection
        assertRestriction("{\"_id\":{\"$in\":[1,2,3]},\"$and\":[{\"_id\":{\"$in\":[4,3,2]}}]}", 2, 3);
        assertRestriction("{\"_id\":{\"$eq\":1,\"$in\":[2,3]}}");
        // nothing matches, whether _id is in the filter or not
        for (String filter : List.of("{\"_id\":{\"$in\":[]}}", "{\"_id\":1,\"$or\":[]}", "{\"$or\":[]}",
                                     "{\"$not\":{}}",
                                     "{\"_id\":{\"$exists\":false}}", "{\"a\":1,\"$or\":[{\"b\":{\"$in\":[]}}]}"))
            assertRestriction(filter);
        // the rest is left to the matcher
        assertRestriction("{\"_id\":{\"$in\":[1,2],\"$ne\":1,\"$gt\":5}}", 1, 2);
        assertRestriction("{\"_id\":1,\"$or\":[{\"_id\":2},{\"a\":1}]}", 1);

        for (String filter : List.of("{}", "{\"a\":1}", "{\"_id\":{\"$ne\":1}}", "{\"_id\":{\"$gt\":1}}",
                                     "{\"_id\":{\"$nin\":[1]}}", "{\"$or\":[{\"_id\":1},{\"_id\":2}]}",
                                     "{\"$or\":[{\"_id\":1},{\"a\":2}]}", "{\"$not\":{\"_id\":1}}",
                                     "{\"_id\":{\"$exists\":true}}", "{\"$or\":[{},{\"_id\":1}]}"))
            assertThat(conditions(Int32Type.instance, filter).restriction()).as(filter).isNull();
    }

    private static void assertRestriction(String filter, Integer... keys) throws Exception
    {
        List<ByteBuffer> expected = new ArrayList<>();
        for (Integer key : keys)
            expected.add(Int32Type.instance.decompose(key));
        Set<ByteBuffer> restriction = conditions(Int32Type.instance, filter).restriction();
        assertThat(restriction).as(filter).containsExactlyElementsOf(expected);
        assertThatThrownBy(() -> restriction.add(ByteBuffer.allocate(4)))
        .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    public void testNamedKeysAndTheOtherRows() throws Exception
    {
        assertNamedKeys("{\"_id\":1}", "{\"$or\":[]}", 1);
        assertNamedKeys("{\"$or\":[{\"_id\":{\"$in\":[1,2]}},{\"a\":1}]}", "{\"a\":1}", 1, 2);
        assertNamedKeys("{\"$or\":[{\"_id\":1},{\"a\":1},{\"_id\":2},{\"b\":1}]}", "{\"$or\":[{\"a\":1},{\"b\":1}]}", 1, 2);
        assertNamedKeys("{\"c\":1,\"$or\":[{\"_id\":1},{\"a\":1}]}", "{\"c\":1,\"a\":1}", 1);
        assertNamedKeys("{\"$and\":[{\"$or\":[{\"_id\":1},{\"a\":1}]},{\"$or\":[{\"_id\":2},{\"b\":1}]}]}", "{\"a\":1,\"b\":1}", 1, 2);
        assertNamedKeys("{\"$or\":[{\"_id\":{\"$in\":[]}},{\"a\":1}]}", "{\"a\":1}");
        // every row needs one of the shorter list
        assertNamedKeys("{\"_id\":{\"$in\":[1,2,3]},\"$or\":[{\"_id\":4},{\"a\":1}]}", "{\"$or\":[]}", 1, 2, 3);
        assertNamedKeys("{\"_id\":{\"$in\":[1,2,3]},\"$and\":[{\"_id\":{\"$in\":[4,3]}}]}", "{\"$or\":[]}", 4, 3);
        // a double negation is none
        assertNamedKeys("{\"$or\":[{\"$not\":{\"_id\":{\"$ne\":1}}},{\"a\":1}]}", "{\"a\":1}", 1);

        for (String filter : List.of("{}", "{\"a\":1}", "{\"$or\":[]}", "{\"$or\":[{\"_id\":{\"$gt\":1}},{\"a\":1}]}", "{\"$or\":[{\"_id\":{\"$nin\":[1]}},{\"a\":1}]}",
                                     "{\"$or\":[{\"$not\":{\"_id\":1}},{\"a\":1}]}"))
        {
            IdConditions conditions = conditions(Int32Type.instance, filter);
            Set<ByteBuffer> named = new LinkedHashSet<>();
            assertThat(conditions.withoutNamedKeys(named)).as(filter).isSameAs(conditions);
            assertThat(named).as(filter).isEmpty();
        }
    }

    private static void assertNamedKeys(String filter, String rest, Integer... keys) throws Exception
    {
        Set<ByteBuffer> named = new LinkedHashSet<>();
        IdConditions conditions = conditions(Int32Type.instance, filter).withoutNamedKeys(named);
        assertThat(FilterPrinter.print(conditions.expression().filter())).as(filter).isEqualTo(FilterPrinter.print(parse(rest).filter()));
        assertThat(named).as(filter).extracting(Int32Type.instance::compose).containsExactly(keys);
    }

    @Test
    public void testEmptyKey() throws Exception
    {
        assertThat(conditions(UTF8Type.instance, "{\"_id\":\"\"}").restriction()).isEmpty();
        assertThat(conditions(BytesType.instance, "{\"_id\":\"0x\"}").restriction()).isEmpty();
        assertThat(conditions(UUIDType.instance, "{\"_id\":\"\"}").restriction()).isEmpty();
        assertThat(conditions(InetAddressType.instance, "{\"_id\":\"\"}").restriction()).isEmpty();
        assertThat(conditions(UTF8Type.instance, "{\"_id\":{\"$in\":[\"\",\"a\"]}}").restriction())
        .containsExactly(UTF8Type.instance.decompose("a"));

        QueryExpression expression = parse("{\"$or\":[{\"_id\":{\"$ne\":\"\"}},{\"_id\":{\"$nin\":[\"\",\"a\"]}}]}");
        IdConditions conditions = new IdConditions(expression, new IdType(UTF8Type.instance, MAX_NUMBER_LENGTH));
        assertThat(conditions.keys(expression.idConditions().get(0))).isEmpty();
        assertThat(conditions.keys(expression.idConditions().get(1))).hasSize(1);
    }

    @Test
    public void testKeysAndBoundsOfTheConditions() throws Exception
    {
        QueryExpression expression = parse("{\"$or\":[{\"_id\":{\"$gt\":5}},{\"_id\":{\"$nin\":[2,1]}},{\"a\":1}]}");
        IdConditions conditions = new IdConditions(expression, new IdType(Int32Type.instance, MAX_NUMBER_LENGTH));
        List<Filter> members = ((Filter.Group) expression.filter()).members();
        Filter.Condition range = (Filter.Condition) members.get(0);
        Filter.Condition list = (Filter.Condition) members.get(1);
        assertThat(conditions.bound(range).number()).isEqualTo(5L);
        assertThat(conditions.keys(list))
        .containsExactly(Int32Type.instance.decompose(2), Int32Type.instance.decompose(1));
        assertThatThrownBy(() -> conditions.keys(range)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> conditions.bound(list)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> conditions.keys((Filter.Condition) members.get(2)))
        .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testPathOfAnInvalidLiteral() throws Exception
    {
        String message = "Not a value of the partition key, of type int, at path ";
        assertInvalid(Int32Type.instance, "{\"_id\":\"x\"}", message + "'filter._id'");
        assertInvalid(Int32Type.instance, "{\"a\":1,\"_id\":{\"$ne\":\"x\"}}", message + "'filter._id.$ne'");
        assertInvalid(Int32Type.instance, "{\"_id\":{\"$gt\":\"x\"}}", message + "'filter._id.$gt'");
        assertInvalid(Int32Type.instance, "{\"_id\":{\"$in\":[1,2.5,\"x\"]}}", message + "'filter._id.$in.1'");
        assertInvalid(Int32Type.instance, "{\"$and\":[{\"_id\":1},{\"$not\":{\"_id\":{\"$nin\":[1.5]}}}]}",
                      message + "'filter.$and.1.$not._id.$nin.0'");
        // also where they do not change the result
        assertInvalid(Int32Type.instance, "{\"$or\":[{},{\"_id\":{\"$date\":1}}]}", message + "'filter.$or.1._id'");
        assertInvalid(Int32Type.instance, "{\"$and\":[{\"$or\":[]},{\"_id\":2147483648}]}",
                      message + "'filter.$and.1._id'");
        assertInvalid(UUIDType.instance, "{\"$or\":[{},{\"_id\":{\"$lt\":\"" + ID + "\"}}]}",
                      "Partition keys of type uuid have no order: only equality is accepted, " +
                      "at path 'filter.$or.1._id.$lt'");
    }

    @Test
    public void testCompositeKey() throws Exception
    {
        assertThat(new IdConditions(parse("{\"a\":1,\"b._id\":1}"), null).restriction()).isNull();
        assertThat(new IdConditions(parse("{\"$or\":[]}"), null).restriction()).isEmpty();
        String first = "{\"a\":{\"$ne\":1},\"_id\":1,\"$or\":[{\"_id\":2},{\"b\":1}]}";
        assertThatThrownBy(() -> new IdConditions(parse(first), null)).hasMessageEndingWith("at path 'filter._id'");
        String message = "_id is not accepted on a table whose partition key has several columns, at path ";
        for (String condition : List.of("1", "{\"$exists\":true}", "{\"$in\":[]}", "{\"$gt\":1}"))
        {
            assertThatThrownBy(() -> new IdConditions(parse("{\"$or\":[{},{\"_id\":" + condition + "}]}"), null))
            .isInstanceOf(InvalidExpressionException.class).hasMessage(message + "'filter.$or.1._id'");
        }
    }

    /**
     * Random keys, written as literals in the way of their type.
     */
    @Test
    public void testRandomKeysFromTheirLiterals() throws Exception
    {
        assertRoundTrip(ByteType.instance, random -> (byte) random.nextInt(), Object::toString);
        assertRoundTrip(ShortType.instance, random -> (short) random.nextInt(), Object::toString);
        assertRoundTrip(Int32Type.instance, Random::nextInt, Object::toString);
        assertRoundTrip(LongType.instance, random -> random.nextLong() >> random.nextInt(64), Object::toString);
        assertRoundTrip(FloatType.instance, IdConditionsTest::randomFloat, Object::toString);
        assertRoundTrip(DoubleType.instance, IdConditionsTest::randomDouble, Object::toString);
        assertRoundTrip(IntegerType.instance, random -> new BigInteger(random.nextInt(300), random).negate(),
                        Object::toString);
        assertRoundTrip(DecimalType.instance,
                        random -> new BigDecimal(new BigInteger(random.nextInt(200), random),
                        random.nextInt(400) - 200),
                        Object::toString);
        assertRoundTrip(BooleanType.instance, Random::nextBoolean, Object::toString);
        assertRoundTrip(TimestampType.instance, random -> new Date(random.nextLong()),
                        date -> "{\"$date\":" + date.getTime() + '}');
        assertRoundTrip(UUIDType.instance, random -> new UUID(random.nextLong(), random.nextLong()),
                        uuid -> "{\"$uuid\":\"" + uuid + "\"}");
        assertRoundTrip(UTF8Type.instance, IdConditionsTest::randomString, IdConditionsTest::json);
        assertRoundTrip(AsciiType.instance, random -> randomString(random).replaceAll("[^\\x00-\\x7f]", "x"),
                        IdConditionsTest::json);

        // as CQL writes them, without the quotes around the whole
        for (AbstractType<?> type : List.of(UUIDType.instance, SimpleDateType.instance, TimeType.instance,
                                            InetAddressType.instance, BytesType.instance, TUPLE, LIST, SET, MAP, UDT))
        {
            Random random = new Random(0);
            for (int i = 0; i < 2_000; i++)
            {
                ByteBuffer key = randomKey(type, random);
                String literal = type.asCQL3Type().toCQLLiteral(key);
                if (literal.startsWith("'"))
                    literal = literal.substring(1, literal.length() - 1);
                assertThat(key(type, json(literal))).as("%s, key %d: %s", type.asCQL3Type(), i, literal).isEqualTo(key);
            }
        }
    }

    private static <T> void assertRoundTrip(AbstractType<T> type,
                                            Function<Random, T> generator,
                                            Function<T, String> toLiteral) throws Exception
    {
        Random random = new Random(0);
        for (int i = 0; i < 5_000; i++)
        {
            T value = generator.apply(random);
            String literal = toLiteral.apply(value);
            ByteBuffer key = type.decompose(value);
            assertThat(key(type, literal)).as("%s, key %d: %s", type.asCQL3Type(), i, literal).isEqualTo(key);
        }
    }

    private static Float randomFloat(Random random)
    {
        float value = Float.intBitsToFloat(random.nextInt());
        return Float.isFinite(value) ? value : 0.1f;
    }

    private static Double randomDouble(Random random)
    {
        double value = Double.longBitsToDouble(random.nextLong());
        return Double.isFinite(value) ? value : 0.1;
    }

    private static String randomString(Random random)
    {
        String[] parts = { "a", "'", "''", "\"", "(", ")", "\\", "\u0000", "\u20ac", "\ud83d\ude00", ", ", "null",
                           "?", "--" };
        StringBuilder string = new StringBuilder("k");
        for (int i = random.nextInt(8); i > 0; i--)
            string.append(parts[random.nextInt(parts.length)]);
        return string.toString();
    }

    private static ByteBuffer randomKey(AbstractType<?> type, Random random)
    {
        byte[] bytes = new byte[type == InetAddressType.instance && random.nextBoolean() ? 4 : 16];
        random.nextBytes(bytes);
        if (type == UUIDType.instance || type == InetAddressType.instance || type == BytesType.instance)
            return ByteBuffer.wrap(bytes);
        if (type == SimpleDateType.instance)
            return SimpleDateType.instance.decompose(Integer.MIN_VALUE + random.nextInt(100_000));
        if (type == TimeType.instance)
            return TimeType.instance.decompose((random.nextLong() >>> 1) % 86_400_000_000_000L);
        if (type == LIST)
            return ListType.getInstance(Int32Type.instance, false).decompose(integers(random));
        if (type == SET)
            return SetType.getInstance(Int32Type.instance, false).decompose(Set.copyOf(integers(random)));
        if (type == MAP)
            return MapType.getInstance(UTF8Type.instance, FloatType.instance, false)
                          .decompose(Map.of(randomString(random), randomFloat(random)));
        ByteBuffer second = type == TUPLE ? UTF8Type.instance.decompose(randomString(random)) : ByteBuffer.wrap(bytes);
        return TupleType.buildValue(new ByteBuffer[]{ Int32Type.instance.decompose(random.nextInt()), second });
    }

    private static List<Integer> integers(Random random)
    {
        List<Integer> integers = new ArrayList<>();
        for (int i = random.nextInt(4); i > 0; i--)
            integers.add(random.nextInt());
        return integers;
    }

    private static String json(String text)
    {
        return '"' + new String(JsonStringEncoder.getInstance().quoteAsString(text)) + '"';
    }

    private static QueryExpression parse(String filter) throws InvalidExpressionException
    {
        ByteBuffer text = ByteBuffer.wrap(("{\"filter\":" + filter + '}').getBytes(StandardCharsets.UTF_8));
        return QueryExpressionParser.parseStatement(text, MAX_NUMBER_LENGTH, Texts.NO_PATHS);
    }

    private static IdConditions conditions(AbstractType<?> type, String filter) throws InvalidExpressionException
    {
        return new IdConditions(parse(filter), new IdType(type, MAX_NUMBER_LENGTH));
    }

    private static ByteBuffer key(AbstractType<?> type, String literal) throws InvalidExpressionException
    {
        Set<ByteBuffer> keys = conditions(type, "{\"_id\":" + literal + '}').restriction();
        assertThat(keys).as(literal).hasSize(1);
        return keys.iterator().next();
    }

    private static IdValue bound(AbstractType<?> type, String literal) throws InvalidExpressionException
    {
        QueryExpression expression = parse("{\"_id\":{\"$gte\":" + literal + "}}");
        return new IdConditions(expression, new IdType(type, MAX_NUMBER_LENGTH))
               .bound((Filter.Condition) expression.filter());
    }

    private static IdValue value(AbstractType<?> type, ByteBuffer key)
    {
        return new IdType(type, MAX_NUMBER_LENGTH).value(key);
    }

    private static void assertKey(AbstractType<?> type, String literal, String hex) throws InvalidExpressionException
    {
        assertThat(BytesType.instance.getString(key(type, literal))).as(literal).isEqualTo(hex);
    }

    private static void assertNoKey(AbstractType<?> type, String... literals)
    {
        for (String literal : literals)
            assertInvalid(type, "{\"_id\":" + literal + '}',
                          "Not a value of the partition key, of type " + type.asCQL3Type() + ", at path 'filter._id'");
    }

    private static void assertNoBound(AbstractType<?> type, String literal, String message)
    {
        assertInvalid(type, "{\"_id\":{\"$lt\":" + literal + "}}", message + ", at path 'filter._id.$lt'");
    }

    private static void assertInvalid(AbstractType<?> type, String filter, String message)
    {
        assertThatThrownBy(() -> conditions(type, filter)).as(filter)
                                                          .isInstanceOf(InvalidExpressionException.class)
                                                          .hasMessage(message);
    }
}
