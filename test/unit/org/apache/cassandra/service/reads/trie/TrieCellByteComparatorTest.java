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

package org.apache.cassandra.service.reads.trie;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.function.Supplier;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.FieldIdentifier;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.ByteType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.InetAddressType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.ReversedType;
import org.apache.cassandra.db.marshal.ShortType;
import org.apache.cassandra.db.marshal.SimpleDateType;
import org.apache.cassandra.db.marshal.TimeType;
import org.apache.cassandra.db.marshal.TimeUUIDType;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.TimeUUID;

import static org.junit.Assert.assertEquals;

public class TrieCellByteComparatorTest
{
    private static final int RANDOM_VALUES = 40;
    private static final long SEED = 0x5eedL;

    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testStringAndBytesTypes()
    {
        Random random = new Random(SEED);
        List<ByteBuffer> strings = withEmpty(values(random, () -> UTF8Type.instance.decompose(randomString(random))));
        strings.add(UTF8Type.instance.decompose("ab"));
        strings.add(UTF8Type.instance.decompose("abc"));
        strings.add(UTF8Type.instance.decompose("\u00e9t\u00e9"));
        checkBothDirections(UTF8Type.instance, strings, random);
        checkBothDirections(AsciiType.instance, withEmpty(values(random, () -> AsciiType.instance.decompose(randomString(random)))), random);
        checkBothDirections(BytesType.instance, withEmpty(values(random, () -> randomBytes(random, random.nextInt(6)))), random);
    }

    @Test
    public void testTemporalTypes()
    {
        Random random = new Random(SEED);
        checkBothDirections(SimpleDateType.instance, withEmpty(values(random, () -> ByteBufferUtil.bytes(random.nextInt()))), random);
        checkBothDirections(TimeType.instance, withEmpty(values(random, () -> ByteBufferUtil.bytes(Math.abs(random.nextLong() % 86_400_000_000_000L)))), random);
        checkBothDirections(TimestampType.instance, withEmpty(values(random, () -> ByteBufferUtil.bytes(random.nextLong()))), random);
    }

    @Test
    public void testBooleanType()
    {
        Random random = new Random(SEED);
        List<ByteBuffer> values = new ArrayList<>();
        for (byte b : new byte[]{ 0, 1, 2, (byte) 0x80, (byte) 0xFF })
            values.add(ByteBuffer.wrap(new byte[]{ b }));
        checkBothDirections(BooleanType.instance, withEmpty(values), random);
    }

    @Test
    public void testIntegerTypes()
    {
        Random random = new Random(SEED);
        List<ByteBuffer> ints = withEmpty(values(random, () -> Int32Type.instance.decompose(random.nextInt())));
        ints.add(Int32Type.instance.decompose(Integer.MIN_VALUE));
        ints.add(Int32Type.instance.decompose(Integer.MAX_VALUE));
        ints.add(Int32Type.instance.decompose(0));
        ints.add(Int32Type.instance.decompose(-1));
        checkBothDirections(Int32Type.instance, ints, random);

        List<ByteBuffer> longs = withEmpty(values(random, () -> LongType.instance.decompose(random.nextLong())));
        longs.add(LongType.instance.decompose(Long.MIN_VALUE));
        longs.add(LongType.instance.decompose(Long.MAX_VALUE));
        longs.add(LongType.instance.decompose(-1L));
        checkBothDirections(LongType.instance, longs, random);

        // Empty short and tinyint values cannot be compared by their validators.
        List<ByteBuffer> shorts = values(random, () -> ShortType.instance.decompose((short) random.nextInt()));
        shorts.add(ShortType.instance.decompose(Short.MIN_VALUE));
        shorts.add(ShortType.instance.decompose(Short.MAX_VALUE));
        checkBothDirections(ShortType.instance, shorts, random);

        List<ByteBuffer> bytes = values(random, () -> ByteType.instance.decompose((byte) random.nextInt()));
        bytes.add(ByteType.instance.decompose(Byte.MIN_VALUE));
        bytes.add(ByteType.instance.decompose(Byte.MAX_VALUE));
        checkBothDirections(ByteType.instance, bytes, random);

        checkBothDirections(IntegerType.instance, withEmpty(values(random, () -> IntegerType.instance.decompose(new BigInteger(70, random).subtract(BigInteger.ONE.shiftLeft(69))))), random);
        checkBothDirections(DecimalType.instance, withEmpty(values(random, () -> DecimalType.instance.decompose(new BigDecimal(random.nextGaussian() * 1000)))), random);
    }

    @Test
    public void testFloatingPointTypes()
    {
        Random random = new Random(SEED);
        List<ByteBuffer> floats = withEmpty(values(random, () -> FloatType.instance.decompose(random.nextFloat() * 200 - 100)));
        for (int bits : new int[]{ 0x7fc00000, 0xffc00000, 0x7f800001, 0xff800001, 0x7fffffff, 0x80000000, 0x00000000, 0x7f800000, 0xff800000, 0x00000001 })
            floats.add(ByteBufferUtil.bytes(bits));
        checkBothDirections(FloatType.instance, floats, random);

        List<ByteBuffer> doubles = withEmpty(values(random, () -> DoubleType.instance.decompose(random.nextGaussian() * 1e6)));
        for (long bits : new long[]{ 0x7ff8000000000000L, 0xfff8000000000000L, 0x7ff0000000000001L, 0xfff0000000000001L,
                                     0x8000000000000000L, 0L, 0x7ff0000000000000L, 0xfff0000000000000L, 1L })
            doubles.add(ByteBufferUtil.bytes(bits));
        checkBothDirections(DoubleType.instance, doubles, random);
    }

    @Test
    public void testUUIDTypes()
    {
        Random random = new Random(SEED);
        List<ByteBuffer> uuids = withEmpty(values(random, () -> UUIDType.instance.decompose(new UUID(random.nextLong(), random.nextLong()))));
        for (int i = 0; i < 10; i++)
        {
            uuids.add(UUIDType.instance.decompose(TimeUUID.Generator.nextTimeAsUUID()));
            uuids.add(UUIDType.instance.decompose(UUID.nameUUIDFromBytes(randomBytes(random, 8).array())));
        }
        checkBothDirections(UUIDType.instance, uuids, random);

        List<ByteBuffer> timeUUIDs = new ArrayList<>();
        for (int i = 0; i < RANDOM_VALUES; i++)
        {
            UUID base = TimeUUID.Generator.nextTimeAsUUID();
            // Vary the least significant bytes across both signs.
            timeUUIDs.add(UUIDType.instance.decompose(new UUID(base.getMostSignificantBits(), random.nextLong())));
        }
        checkBothDirections(TimeUUIDType.instance, withEmpty(timeUUIDs), random);
    }

    @Test
    public void testOtherTypesUseTheValidator() throws UnknownHostException
    {
        Random random = new Random(SEED);
        List<ByteBuffer> addresses = new ArrayList<>();
        for (int i = 0; i < RANDOM_VALUES; i++)
            addresses.add(InetAddressType.instance.decompose(InetAddress.getByAddress(randomBytes(random, random.nextBoolean() ? 4 : 16).array())));
        checkBothDirections(InetAddressType.instance, withEmpty(addresses), random);

        TupleType tuple = new TupleType(Arrays.asList(Int32Type.instance, UTF8Type.instance), false);
        checkBothDirections(tuple, withEmpty(values(random, () -> TupleType.buildValue(Int32Type.instance.decompose(random.nextInt(5)),
                                                                                         UTF8Type.instance.decompose(randomString(random))))), random);

        UserType udt = new UserType("ks", ByteBufferUtil.bytes("udt"),
                                    Arrays.asList(FieldIdentifier.forUnquoted("a"), FieldIdentifier.forUnquoted("b")),
                                    Arrays.asList(LongType.instance, FloatType.instance),
                                    false);
        checkBothDirections(udt, withEmpty(values(random, () -> TupleType.buildValue(LongType.instance.decompose((long) random.nextInt(4)),
                                                                                       FloatType.instance.decompose(random.nextFloat())))), random);

        ListType<Integer> frozenList = ListType.getInstance(Int32Type.instance, false);
        checkBothDirections(frozenList, withEmpty(values(random, () -> {
            List<Integer> list = new ArrayList<>();
            for (int i = random.nextInt(3); i > 0; i--)
                list.add(random.nextInt(10));
            return frozenList.decompose(list);
        })), random);
    }

    private static void checkBothDirections(AbstractType<?> type, List<ByteBuffer> values, Random random)
    {
        check(type, values, random);
        check(ReversedType.getInstance(type), values, random);
    }

    /// Compares every pair of values embedded at random offsets of larger arrays.
    private static void check(AbstractType<?> type, List<ByteBuffer> values, Random random)
    {
        TrieCellByteComparator comparator = new TrieCellByteComparator(type);
        byte[][] arrays = new byte[values.size()][];
        int[] offsets = new int[values.size()];
        for (int i = 0; i < values.size(); i++)
        {
            ByteBuffer value = values.get(i);
            offsets[i] = random.nextInt(5);
            arrays[i] = new byte[offsets[i] + value.remaining() + random.nextInt(5)];
            random.nextBytes(arrays[i]);
            value.duplicate().get(arrays[i], offsets[i], value.remaining());
        }
        for (int i = 0; i < values.size(); i++)
        {
            for (int j = 0; j < values.size(); j++)
            {
                int expected = Integer.signum(type.compare(values.get(i), values.get(j)));
                int actual = Integer.signum(comparator.compare(arrays[i], offsets[i], values.get(i).remaining(),
                                                               arrays[j], offsets[j], values.get(j).remaining()));
                assertEquals(String.format("%s: %s vs %s", type.asCQL3Type(),
                                           ByteBufferUtil.bytesToHex(values.get(i)), ByteBufferUtil.bytesToHex(values.get(j))),
                             expected, actual);
            }
        }
    }

    private static List<ByteBuffer> values(Random random, Supplier<ByteBuffer> supplier)
    {
        List<ByteBuffer> values = new ArrayList<>();
        for (int i = 0; i < RANDOM_VALUES; i++)
            values.add(supplier.get());
        // Repeat some values so that equal pairs are compared too.
        values.add(values.get(random.nextInt(RANDOM_VALUES)));
        return values;
    }

    private static List<ByteBuffer> withEmpty(List<ByteBuffer> values)
    {
        values.add(ByteBufferUtil.EMPTY_BYTE_BUFFER);
        return values;
    }

    private static String randomString(Random random)
    {
        StringBuilder sb = new StringBuilder();
        for (int i = random.nextInt(5); i > 0; i--)
            sb.append((char) ('a' + random.nextInt(4)));
        return sb.toString();
    }

    private static ByteBuffer randomBytes(Random random, int length)
    {
        byte[] bytes = new byte[length];
        random.nextBytes(bytes);
        return ByteBuffer.wrap(bytes);
    }
}
