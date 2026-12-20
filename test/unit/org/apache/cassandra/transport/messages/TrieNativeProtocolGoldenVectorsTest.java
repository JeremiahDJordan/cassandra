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

package org.apache.cassandra.transport.messages;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.UUID;

import org.junit.Test;

import org.apache.cassandra.cql3.Duration;
import org.apache.cassandra.cql3.FieldIdentifier;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.marshal.ByteType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.DurationType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.InetAddressType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.ReversedType;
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
import org.apache.cassandra.dht.ByteOrderedPartitioner;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.RandomPartitioner;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/// Golden OSS50 byte-comparable test vectors for every CQL type supported by CEP-57 Stage B3
/// (single types, reversed types, frozen collections/tuples/UDTs, composite partition keys,
/// clustering keys, and Murmur3 DecoratedKey encodings).
///
/// The same vector set can be exported to JSON via `main(new String[]{ <path> })`
/// so Java and Rust drivers verify bit-for-bit OSS50 parity.
public class TrieNativeProtocolGoldenVectorsTest
{
    private static final ByteComparable.Version V = ByteComparable.Version.OSS50;

    static final class Vector
    {
        final String category;
        final String typeName;
        final String label;
        final byte[] cqlBytes;
        final byte[] oss50Bytes;

        Vector(String category, String typeName, String label, byte[] cqlBytes, byte[] oss50Bytes)
        {
            this.category = category;
            this.typeName = typeName;
            this.label = label;
            this.cqlBytes = cqlBytes;
            this.oss50Bytes = oss50Bytes;
        }
    }

    private static byte[] drain(ByteSource src)
    {
        return ByteSourceInverse.readBytes(src);
    }

    private static byte[] toOss50(ByteComparable bc)
    {
        return drain(bc.asComparableBytes(V));
    }

    private static byte[] encodeTypeOss50(AbstractType<?> type, ByteBuffer value)
    {
        ByteSource src = type.asComparableBytes(value.duplicate(), V);
        return src == null ? new byte[0] : drain(src);
    }

    private static int compareUnsigned(byte[] a, byte[] b)
    {
        int len = Math.min(a.length, b.length);
        for (int i = 0; i < len; i++)
        {
            int cmp = Integer.compare(a[i] & 0xFF, b[i] & 0xFF);
            if (cmp != 0)
                return cmp;
        }
        return Integer.compare(a.length, b.length);
    }

    private static <T> void addTypeVectors(List<Vector> out,
                                           String typeName,
                                           AbstractType<T> type,
                                           String[] labels,
                                           ByteBuffer[] values,
                                           boolean checkMonotonicity)
    {
        assertEquals(labels.length, values.length);
        byte[] prevOss50 = null;
        for (int i = 0; i < values.length; i++)
        {
            ByteBuffer raw = values[i];
            byte[] cqlBytes = ByteBufferUtil.getArray(raw);
            byte[] oss50 = encodeTypeOss50(type, raw);

            // Verify server-side round-trip equality under type.compare.
            ByteSource.Peekable peek = ByteSource.peekable(ByteSource.preencoded(oss50, 0, oss50.length));
            ByteBuffer decoded = type.fromComparableBytes(peek, V);
            assertEquals("Round-trip compare mismatch for " + typeName + "/" + labels[i],
                         0,
                         type.compare(raw, decoded));
            assertEquals("Unconsumed trailing OSS50 bytes for " + typeName + "/" + labels[i],
                         ByteSource.END_OF_STREAM,
                         peek.next());

            if (checkMonotonicity && prevOss50 != null)
            {
                int typeCmp = type.compare(values[i - 1], raw);
                int byteCmp = compareUnsigned(prevOss50, oss50);
                assertEquals("OSS50 order mismatch for " + typeName + " between " + labels[i - 1] + " and " + labels[i],
                             Integer.signum(typeCmp),
                             Integer.signum(byteCmp));
            }
            prevOss50 = oss50;
            out.add(new Vector("scalar", typeName, labels[i], cqlBytes, oss50));
        }
    }

    static List<Vector> buildAllVectors() throws Exception
    {
        List<Vector> vectors = new ArrayList<>();

        // int
        addTypeVectors(vectors, "int", Int32Type.instance,
                       new String[]{ "min", "neg1", "zero", "pos1", "max" },
                       new ByteBuffer[]{
                           Int32Type.instance.decompose(Integer.MIN_VALUE),
                           Int32Type.instance.decompose(-1),
                           Int32Type.instance.decompose(0),
                           Int32Type.instance.decompose(1),
                           Int32Type.instance.decompose(Integer.MAX_VALUE)
                       }, true);

        // bigint (covering 1-, 2-, 7-, 8-, and 9-byte forms, including 8-byte 49..55-bit boundaries)
        addTypeVectors(vectors, "bigint", LongType.instance,
                       new String[]{
                           "min", "neg_8b", "neg_7b", "neg_1b_min", "neg1", "zero", "pos1",
                           "pos_1b_max", "pos_2b", "pos_7b", "pos_8b_ts", "pos_8b_pow48", "pos_9b", "max"
                       },
                       new ByteBuffer[]{
                           LongType.instance.decompose(Long.MIN_VALUE),
                           LongType.instance.decompose(-(1L << 50)),
                           LongType.instance.decompose(-(1L << 42)),
                           LongType.instance.decompose(-64L),
                           LongType.instance.decompose(-1L),
                           LongType.instance.decompose(0L),
                           LongType.instance.decompose(1L),
                           LongType.instance.decompose(63L),
                           LongType.instance.decompose(1000L),
                           LongType.instance.decompose(1L << 42),
                           LongType.instance.decompose(1_700_000_000_000_000L),
                           LongType.instance.decompose(1L << 48),
                           LongType.instance.decompose(1L << 56),
                           LongType.instance.decompose(Long.MAX_VALUE)
                       }, true);

        // smallint
        addTypeVectors(vectors, "smallint", ShortType.instance,
                       new String[]{ "min", "neg1", "zero", "pos1", "max" },
                       new ByteBuffer[]{
                           ShortType.instance.decompose(Short.MIN_VALUE),
                           ShortType.instance.decompose((short) -1),
                           ShortType.instance.decompose((short) 0),
                           ShortType.instance.decompose((short) 1),
                           ShortType.instance.decompose(Short.MAX_VALUE)
                       }, true);

        // tinyint
        addTypeVectors(vectors, "tinyint", ByteType.instance,
                       new String[]{ "min", "neg1", "zero", "pos1", "max" },
                       new ByteBuffer[]{
                           ByteType.instance.decompose(Byte.MIN_VALUE),
                           ByteType.instance.decompose((byte) -1),
                           ByteType.instance.decompose((byte) 0),
                           ByteType.instance.decompose((byte) 1),
                           ByteType.instance.decompose(Byte.MAX_VALUE)
                       }, true);

        // varint (including full-form MSB-flipped boundaries)
        addTypeVectors(vectors, "varint", IntegerType.instance,
                       new String[]{
                           "huge_neg", "neg_2pow64", "neg_2pow63", "neg256", "neg129", "neg128", "neg1",
                           "zero", "pos1", "pos127", "pos128", "pos256", "pos_2pow63_minus1", "pos_2pow64", "huge_pos"
                       },
                       new ByteBuffer[]{
                           IntegerType.instance.decompose(new BigInteger("-123456789012345678901234567890")),
                           IntegerType.instance.decompose(BigInteger.ONE.shiftLeft(64).negate()),
                           IntegerType.instance.decompose(BigInteger.valueOf(Long.MIN_VALUE)),
                           IntegerType.instance.decompose(BigInteger.valueOf(-256)),
                           IntegerType.instance.decompose(BigInteger.valueOf(-129)),
                           IntegerType.instance.decompose(BigInteger.valueOf(-128)),
                           IntegerType.instance.decompose(BigInteger.valueOf(-1)),
                           IntegerType.instance.decompose(BigInteger.ZERO),
                           IntegerType.instance.decompose(BigInteger.ONE),
                           IntegerType.instance.decompose(BigInteger.valueOf(127)),
                           IntegerType.instance.decompose(BigInteger.valueOf(128)),
                           IntegerType.instance.decompose(BigInteger.valueOf(256)),
                           IntegerType.instance.decompose(BigInteger.valueOf(Long.MAX_VALUE)),
                           IntegerType.instance.decompose(BigInteger.ONE.shiftLeft(64)),
                           IntegerType.instance.decompose(new BigInteger("123456789012345678901234567890"))
                       }, true);

        // float
        addTypeVectors(vectors, "float", FloatType.instance,
                       new String[]{ "neg_inf", "neg_one", "neg_zero", "pos_zero", "pos_one", "pos_inf", "nan" },
                       new ByteBuffer[]{
                           FloatType.instance.decompose(Float.NEGATIVE_INFINITY),
                           FloatType.instance.decompose(-1.5f),
                           FloatType.instance.decompose(-0.0f),
                           FloatType.instance.decompose(0.0f),
                           FloatType.instance.decompose(1.5f),
                           FloatType.instance.decompose(Float.POSITIVE_INFINITY),
                           FloatType.instance.decompose(Float.NaN)
                       }, true);

        // double
        addTypeVectors(vectors, "double", DoubleType.instance,
                       new String[]{ "neg_inf", "neg_pi", "neg_zero", "pos_zero", "pos_pi", "pos_inf", "nan" },
                       new ByteBuffer[]{
                           DoubleType.instance.decompose(Double.NEGATIVE_INFINITY),
                           DoubleType.instance.decompose(-Math.PI),
                           DoubleType.instance.decompose(-0.0d),
                           DoubleType.instance.decompose(0.0d),
                           DoubleType.instance.decompose(Math.PI),
                           DoubleType.instance.decompose(Double.POSITIVE_INFINITY),
                           DoubleType.instance.decompose(Double.NaN)
                       }, true);

        // decimal
        addTypeVectors(vectors, "decimal", DecimalType.instance,
                       new String[]{ "neg_big", "neg_frac", "zero", "pos_frac", "pos_one", "pos_big" },
                       new ByteBuffer[]{
                           DecimalType.instance.decompose(new BigDecimal("-9876543210.123456")),
                           DecimalType.instance.decompose(new BigDecimal("-0.0005")),
                           DecimalType.instance.decompose(BigDecimal.ZERO),
                           DecimalType.instance.decompose(new BigDecimal("0.0005")),
                           DecimalType.instance.decompose(new BigDecimal("1.00")),
                           DecimalType.instance.decompose(new BigDecimal("9876543210.123456"))
                       }, true);

        // text (UTF8) including empty, embedded NUL, and multi-byte UTF-8
        addTypeVectors(vectors, "text", UTF8Type.instance,
                       new String[]{ "empty", "nul_byte", "a", "a_nul_b", "ab", "utf8_accent", "utf8_emoji" },
                       new ByteBuffer[]{
                           UTF8Type.instance.decompose(""),
                           UTF8Type.instance.decompose("\u0000"),
                           UTF8Type.instance.decompose("a"),
                           UTF8Type.instance.decompose("a\u0000b"),
                           UTF8Type.instance.decompose("ab"),
                           UTF8Type.instance.decompose("caf\u00e9"),
                           UTF8Type.instance.decompose("\uD83D\uDE80")
                       }, true);

        // ascii
        addTypeVectors(vectors, "ascii", AsciiType.instance,
                       new String[]{ "empty", "nul", "hello", "world" },
                       new ByteBuffer[]{
                           AsciiType.instance.decompose(""),
                           AsciiType.instance.decompose("\u0000"),
                           AsciiType.instance.decompose("hello"),
                           AsciiType.instance.decompose("world")
                       }, true);

        // blob (with 0x00 and 0xFF edge cases)
        addTypeVectors(vectors, "blob", BytesType.instance,
                       new String[]{ "empty", "zero", "zero_zero", "zero_ff", "ff", "mixed" },
                       new ByteBuffer[]{
                           ByteBuffer.wrap(new byte[0]),
                           ByteBuffer.wrap(new byte[]{ 0x00 }),
                           ByteBuffer.wrap(new byte[]{ 0x00, 0x00 }),
                           ByteBuffer.wrap(new byte[]{ 0x00, (byte) 0xFF }),
                           ByteBuffer.wrap(new byte[]{ (byte) 0xFF }),
                           ByteBuffer.wrap(new byte[]{ 0x01, 0x00, (byte) 0xFE, (byte) 0xFF })
                       }, true);

        // boolean
        addTypeVectors(vectors, "boolean", BooleanType.instance,
                       new String[]{ "false", "true" },
                       new ByteBuffer[]{
                           BooleanType.instance.decompose(false),
                           BooleanType.instance.decompose(true)
                       }, true);

        // uuid
        addTypeVectors(vectors, "uuid", UUIDType.instance,
                       new String[]{ "nil", "v4_a", "v4_b", "max" },
                       new ByteBuffer[]{
                           UUIDType.instance.decompose(new UUID(0L, 0L)),
                           UUIDType.instance.decompose(UUID.fromString("12345678-1234-4123-8123-123456789abc")),
                           UUIDType.instance.decompose(UUID.fromString("87654321-4321-4321-9321-cba987654321")),
                           UUIDType.instance.decompose(new UUID(-1L, -1L))
                       }, false);

        // timeuuid
        TimeUUID tu1 = TimeUUID.fromString("10000000-0000-11ee-8000-000000000001");
        TimeUUID tu2 = TimeUUID.fromString("20000000-0000-11ee-8000-000000000002");
        addTypeVectors(vectors, "timeuuid", TimeUUIDType.instance,
                       new String[]{ "t1", "t2" },
                       new ByteBuffer[]{
                           TimeUUIDType.instance.decompose(tu1),
                           TimeUUIDType.instance.decompose(tu2)
                       }, true);

        // timestamp
        addTypeVectors(vectors, "timestamp", TimestampType.instance,
                       new String[]{ "pre_epoch", "epoch", "y2026", "post_2038" },
                       new ByteBuffer[]{
                           TimestampType.instance.decompose(new Date(-86400_000L)),
                           TimestampType.instance.decompose(new Date(0L)),
                           TimestampType.instance.decompose(new Date(1797638400_000L)),
                           TimestampType.instance.decompose(new Date(2500000000_000L))
                       }, true);

        // date (SimpleDateType: unsigned 32-bit days centered at 2^31)
        addTypeVectors(vectors, "date", SimpleDateType.instance,
                       new String[]{ "min", "epoch", "y2026", "max" },
                       new ByteBuffer[]{
                           SimpleDateType.instance.decompose(0),
                           SimpleDateType.instance.decompose(Integer.MIN_VALUE),
                           SimpleDateType.instance.decompose(Integer.MIN_VALUE + 20806),
                           SimpleDateType.instance.decompose(-1)
                       }, true);

        // time (nanoseconds since midnight)
        addTypeVectors(vectors, "time", TimeType.instance,
                       new String[]{ "midnight", "noon", "end_of_day" },
                       new ByteBuffer[]{
                           TimeType.instance.decompose(0L),
                           TimeType.instance.decompose(12L * 3600L * 1_000_000_000L),
                           TimeType.instance.decompose(86_399_999_999_999L)
                       }, true);

        // inet (IPv4 and IPv6)
        addTypeVectors(vectors, "inet", InetAddressType.instance,
                       new String[]{ "ipv4_zero", "ipv4_loopback", "ipv4_max", "ipv6_loopback", "ipv6_doc" },
                       new ByteBuffer[]{
                           InetAddressType.instance.decompose(InetAddress.getByName("0.0.0.0")),
                           InetAddressType.instance.decompose(InetAddress.getByName("127.0.0.1")),
                           InetAddressType.instance.decompose(InetAddress.getByName("255.255.255.255")),
                           InetAddressType.instance.decompose(InetAddress.getByName("::1")),
                           InetAddressType.instance.decompose(InetAddress.getByName("2001:db8::1"))
                       }, false);

        // duration
        addTypeVectors(vectors, "duration", DurationType.instance,
                       new String[]{ "zero", "pos_1d", "neg_1d", "mixed" },
                       new ByteBuffer[]{
                           DurationType.instance.decompose(Duration.newInstance(0, 0, 0L)),
                           DurationType.instance.decompose(Duration.newInstance(0, 1, 0L)),
                           DurationType.instance.decompose(Duration.newInstance(0, -1, 0L)),
                           DurationType.instance.decompose(Duration.newInstance(2, 3, 456_789L))
                       }, false);

        // Reversed clustering component types
        ReversedType<Integer> revInt = ReversedType.getInstance(Int32Type.instance);
        addTypeVectors(vectors, "reversed<int>", revInt,
                       new String[]{ "max", "pos1", "zero", "neg1", "min" },
                       new ByteBuffer[]{
                           Int32Type.instance.decompose(Integer.MAX_VALUE),
                           Int32Type.instance.decompose(1),
                           Int32Type.instance.decompose(0),
                           Int32Type.instance.decompose(-1),
                           Int32Type.instance.decompose(Integer.MIN_VALUE)
                       }, true);

        ReversedType<String> revText = ReversedType.getInstance(UTF8Type.instance);
        addTypeVectors(vectors, "reversed<text>", revText,
                       new String[]{ "z", "ab", "a", "empty" },
                       new ByteBuffer[]{
                           UTF8Type.instance.decompose("z"),
                           UTF8Type.instance.decompose("ab"),
                           UTF8Type.instance.decompose("a"),
                           UTF8Type.instance.decompose("")
                       }, true);

        // Frozen tuple<int, text> including trailing null
        TupleType tupleType = new TupleType(Arrays.asList(Int32Type.instance, UTF8Type.instance));
        addTypeVectors(vectors, "frozen<tuple<int,text>>", tupleType,
                       new String[]{ "t1_trailing_null", "t1", "t2" },
                       new ByteBuffer[]{
                           TupleType.buildValue(ByteBufferAccessor.instance, new ByteBuffer[]{ Int32Type.instance.decompose(1), null }),
                           TupleType.buildValue(ByteBufferAccessor.instance, new ByteBuffer[]{ Int32Type.instance.decompose(1), UTF8Type.instance.decompose("alpha") }),
                           TupleType.buildValue(ByteBufferAccessor.instance, new ByteBuffer[]{ Int32Type.instance.decompose(2), UTF8Type.instance.decompose("beta") })
                       }, true);

        // Frozen UDT {a int, b text}
        UserType udtType = new UserType("ks",
                                        ByteBufferUtil.bytes("my_udt"),
                                        Arrays.asList(FieldIdentifier.forUnquoted("a"), FieldIdentifier.forUnquoted("b")),
                                        Arrays.asList(Int32Type.instance, UTF8Type.instance),
                                        false);
        addTypeVectors(vectors, "frozen<udt<int,text>>", udtType,
                       new String[]{ "u1", "u2" },
                       new ByteBuffer[]{
                           TupleType.buildValue(ByteBufferAccessor.instance, new ByteBuffer[]{ Int32Type.instance.decompose(10), UTF8Type.instance.decompose("x") }),
                           TupleType.buildValue(ByteBufferAccessor.instance, new ByteBuffer[]{ Int32Type.instance.decompose(20), UTF8Type.instance.decompose("y") })
                       }, true);

        // Frozen list<int>, set<text>, map<text, int>
        ListType<Integer> frozenList = ListType.getInstance(Int32Type.instance, false);
        addTypeVectors(vectors, "frozen<list<int>>", frozenList,
                       new String[]{ "empty", "two" },
                       new ByteBuffer[]{
                           frozenList.decompose(Collections.emptyList()),
                           frozenList.decompose(Arrays.asList(1, 2))
                       }, true);

        SetType<String> frozenSet = SetType.getInstance(UTF8Type.instance, false);
        addTypeVectors(vectors, "frozen<set<text>>", frozenSet,
                       new String[]{ "empty", "two" },
                       new ByteBuffer[]{
                           frozenSet.decompose(Collections.emptySet()),
                           frozenSet.decompose(new TreeSet<>(Arrays.asList("a", "b")))
                       }, true);

        MapType<String, Integer> frozenMap = MapType.getInstance(UTF8Type.instance, Int32Type.instance, false);
        Map<String, Integer> m = new LinkedHashMap<>();
        m.put("a", 1);
        m.put("b", 2);
        addTypeVectors(vectors, "frozen<map<text,int>>", frozenMap,
                       new String[]{ "empty", "two" },
                       new ByteBuffer[]{
                           frozenMap.decompose(Collections.emptyMap()),
                           frozenMap.decompose(m)
                       }, true);

        // Composite partition key (int, text) + Murmur3, ByteOrdered, and Random DecoratedKey OSS50 encodings
        CompositeType compPk = CompositeType.getInstance(Int32Type.instance, UTF8Type.instance);
        ByteBuffer pk1 = compPk.decompose(1, "alpha");
        ByteBuffer pk2 = compPk.decompose(2, "beta");
        addTypeVectors(vectors, "composite_pk(int,text)", compPk,
                       new String[]{ "pk1", "pk2" },
                       new ByteBuffer[]{ pk1, pk2 }, true);

        for (Map.Entry<String, ByteBuffer> e : Arrays.asList(
            new AbstractMap.SimpleImmutableEntry<>("int_42", Int32Type.instance.decompose(42)),
            new AbstractMap.SimpleImmutableEntry<>("int_neg1", Int32Type.instance.decompose(-1)),
            new AbstractMap.SimpleImmutableEntry<>("bytes_ff", ByteBuffer.wrap(new byte[]{ (byte) 0xFF })),
            new AbstractMap.SimpleImmutableEntry<>("text_hello", UTF8Type.instance.decompose("hello")),
            new AbstractMap.SimpleImmutableEntry<>("comp_1_alpha", pk1)))
        {
            DecoratedKey dk = Murmur3Partitioner.instance.decorateKey(e.getValue());
            byte[] dkOss50 = toOss50(dk);
            vectors.add(new Vector("decorated_key", "murmur3", e.getKey(), ByteBufferUtil.getArray(e.getValue()), dkOss50));
        }

        for (Map.Entry<String, ByteBuffer> e : Arrays.asList(
            new AbstractMap.SimpleImmutableEntry<>("text_hello", UTF8Type.instance.decompose("hello")),
            new AbstractMap.SimpleImmutableEntry<>("bytes_00ff", ByteBuffer.wrap(new byte[]{ 0x00, (byte) 0xFF }))))
        {
            DecoratedKey bopDk = ByteOrderedPartitioner.instance.decorateKey(e.getValue());
            vectors.add(new Vector("decorated_key", "byte_ordered", e.getKey(), ByteBufferUtil.getArray(e.getValue()), toOss50(bopDk)));
            DecoratedKey rndDk = RandomPartitioner.instance.decorateKey(e.getValue());
            vectors.add(new Vector("decorated_key", "random", e.getKey(), ByteBufferUtil.getArray(e.getValue()), toOss50(rndDk)));
        }

        // Composite clustering key (int ASC, text DESC) with length-prefixed raw component bytes
        ClusteringComparator cmp = new ClusteringComparator(Int32Type.instance, ReversedType.getInstance(UTF8Type.instance));
        Clustering<?> ck1 = Clustering.make(Int32Type.instance.decompose(1), UTF8Type.instance.decompose("z"));
        Clustering<?> ck2 = Clustering.make(Int32Type.instance.decompose(1), UTF8Type.instance.decompose("a"));
        Clustering<?> ck3 = Clustering.make(Int32Type.instance.decompose(2), UTF8Type.instance.decompose("m"));
        byte[] prevCk = null;
        int idx = 0;
        for (Clustering<?> ck : Arrays.asList(ck1, ck2, ck3))
        {
            byte[] ckOss50 = toOss50(cmp.asByteComparable(ck));
            Clustering<?> decoded = cmp.clusteringFromByteComparable(ByteBufferAccessor.instance,
                                                                     v -> ByteSource.preencoded(ckOss50, 0, ckOss50.length),
                                                                     V);
            assertEquals(0, cmp.compare(ck, decoded));
            if (prevCk != null)
                assertTrue(compareUnsigned(prevCk, ckOss50) < 0);
            prevCk = ckOss50;
            vectors.add(new Vector("clustering", "int_asc_text_desc", "ck" + (++idx), packClusteringComponents(ck), ckOss50));
        }

        return vectors;
    }

    private static byte[] packClusteringComponents(Clustering<?> ck)
    {
        int total = 0;
        for (int i = 0; i < ck.size(); i++)
            total += 2 + ck.bufferAt(i).remaining();
        ByteBuffer buf = ByteBuffer.allocate(total);
        for (int i = 0; i < ck.size(); i++)
        {
            ByteBuffer c = ck.bufferAt(i).duplicate();
            buf.putShort((short) c.remaining());
            buf.put(c);
        }
        return buf.array();
    }

    static String toJson(List<Vector> vectors)
    {
        StringBuilder sb = new StringBuilder(16384);
        sb.append("{\n  \"version\": \"OSS50\",\n  \"vectors\": [\n");
        for (int i = 0; i < vectors.size(); i++)
        {
            Vector v = vectors.get(i);
            sb.append("    {\"category\": \"").append(v.category)
              .append("\", \"type\": \"").append(v.typeName)
              .append("\", \"label\": \"").append(v.label)
              .append("\", \"cql_hex\": \"").append(Hex.bytesToHex(v.cqlBytes))
              .append("\", \"oss50_hex\": \"").append(Hex.bytesToHex(v.oss50Bytes))
              .append("\"}").append(i + 1 < vectors.size() ? ",\n" : "\n");
        }
        sb.append("  ]\n}\n");
        return sb.toString();
    }

    @Test
    public void testOss50GoldenVectorsRoundTripAndOrdering() throws Exception
    {
        List<Vector> vectors = buildAllVectors();
        assertTrue("Expected comprehensive OSS50 golden vector coverage", vectors.size() >= 120);

        // Pin independent expected OSS50 hex encodings so encoder regressions are caught directly.
        Map<String, String> byKey = new LinkedHashMap<>();
        for (Vector v : vectors)
            byKey.put(v.category + ":" + v.typeName + ":" + v.label, Hex.bytesToHex(v.oss50Bytes));

        assertEquals("80000000", byKey.get("scalar:int:zero"));
        assertEquals("7fffffff", byKey.get("scalar:int:neg1"));
        assertEquals("80000001", byKey.get("scalar:int:pos1"));
        assertEquals("80", byKey.get("scalar:bigint:zero"));
        assertEquals("7f", byKey.get("scalar:bigint:neg1"));
        assertEquals("ff060a24181e4000", byKey.get("scalar:bigint:pos_8b_ts"));
        assertEquals("ff01000000000000", byKey.get("scalar:bigint:pos_8b_pow48"));
        assertEquals("ff8100000000000000", byKey.get("scalar:bigint:pos_9b"));
        assertEquals("00", byKey.get("scalar:text:empty"));
        assertEquals("6100", byKey.get("scalar:text:a"));
        assertEquals("6100ff6200", byKey.get("scalar:text:a_nul_b"));
        assertEquals("00", byKey.get("scalar:boolean:false"));
        assertEquals("01", byKey.get("scalar:boolean:true"));
        assertEquals("40800000014085ff38", byKey.get("clustering:int_asc_text_desc:ck1"));
    }

    public static void main(String[] args) throws Exception
    {
        if (args.length != 1)
            throw new IllegalArgumentException("Usage: TrieNativeProtocolGoldenVectorsTest <output-json-path>");
        List<Vector> vectors = buildAllVectors();
        Files.write(Paths.get(args[0]), toJson(vectors).getBytes(StandardCharsets.UTF_8));
    }
}
