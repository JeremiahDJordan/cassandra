/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.index.sai.disk.v6;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Random;

import org.junit.Test;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.ReversedType;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.ModernResettableByteBuffersIndexOutput;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.oldlucene.ByteArrayIndexInput;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

import static org.apache.cassandra.db.marshal.ValueGenerator.randomString;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class TermsDistributionTest
{
    static final ByteComparable.Version VERSION = ByteComparable.Version.OSS41;

    @Test
    public void testEmpty()
    {
        AbstractType<Integer> type = Int32Type.instance;
        TermsDistribution td = new TermsDistribution.Builder(type, VERSION, 10, 10, SAIUtil.currentVersion()).build();
        assertEquals(0, td.estimateNumRowsMatchingExact(encode(1)));
        assertEquals(0, td.estimateNumRowsInRange(encode(0), encode(1000)));
    }

    @Test
    public void testExactMatch()
    {
        AbstractType<Integer> type = Int32Type.instance;
        var builder = new TermsDistribution.Builder(type, VERSION, 10, 10, SAIUtil.currentVersion());
        for (int i = 0; i < 1000; i++)
            builder.add(encode(i), 1);
        var td = builder.build();

        // in range:
        assertEquals(1, td.estimateNumRowsMatchingExact(encode(0)));
        assertEquals(1, td.estimateNumRowsMatchingExact(encode(17)));
        assertEquals(1, td.estimateNumRowsMatchingExact(encode(999)));

        // out of range:
        assertEquals(0, td.estimateNumRowsMatchingExact(encode(-1)));
        assertEquals(0, td.estimateNumRowsMatchingExact(encode(1000)));
    }

    @Test
    public void testRangeMatch()
    {
        AbstractType<Integer> type = Int32Type.instance;
        var builder = new TermsDistribution.Builder(type, VERSION, 10, 10, SAIUtil.currentVersion());
        for (int i = 0; i < 1000; i++)
            builder.add(encode(i), 1);
        var td = builder.build();

        // in range:
        assertEquals(10, td.estimateNumRowsInRange(encode(-1), encode(9)));
        assertEquals(10, td.estimateNumRowsInRange(encode(0), encode(10)));
        assertEquals(30, td.estimateNumRowsInRange(encode(15), encode(45)));

        // partially in range
        assertEquals(1000, td.estimateNumRowsInRange(encode(-1), encode(1000)));
        assertEquals(11, td.estimateNumRowsInRange(encode(-1000), encode(10)));
        assertEquals(9, td.estimateNumRowsInRange(encode(990), encode(200000)));

        // out of range:
        assertEquals(0, td.estimateNumRowsInRange(encode(-10), encode(-1)));
        assertEquals(0, td.estimateNumRowsInRange(encode(1000), encode(1003)));

        // test inclusiveness / exclusiveness:
        assertEquals(9, td.estimateNumRowsInRange(encode(0), false, encode(10), false));
        assertEquals(10, td.estimateNumRowsInRange(encode(0), true, encode(10), false));
        assertEquals(10, td.estimateNumRowsInRange(encode(0), false, encode(10), true));
        assertEquals(11, td.estimateNumRowsInRange(encode(0), true, encode(10), true));

        // test one side ranges:
        assertEquals(10, td.estimateNumRowsInRange(null, encode(9)));
        assertEquals(10, td.estimateNumRowsInRange(null, true, encode(10), false));
        assertEquals(10, td.estimateNumRowsInRange(null, false, encode(10), false));
        assertEquals(11, td.estimateNumRowsInRange(null, false, encode(10), true));
        assertEquals(11, td.estimateNumRowsInRange(null, false, encode(10), true));
        assertEquals(10, td.estimateNumRowsInRange(encode(990), true, null, true));
        assertEquals(10, td.estimateNumRowsInRange(encode(990), true, null, false));
        assertEquals(9, td.estimateNumRowsInRange(encode(990), false, null, false));
        assertEquals(9, td.estimateNumRowsInRange(encode(990), false, null, false));
    }

    @Test
    public void testMostFrequentItems()
    {
        int frequentValue = 33; // whatever between 2 and 998
        int frequentCount = 100; // whatever > 1

        AbstractType<Integer> type = Int32Type.instance;
        var builder = new TermsDistribution.Builder(type, VERSION, 10, 10, SAIUtil.currentVersion());
        for (int i = 0; i < 1000; i++)
            builder.add(encode(i), (i == frequentValue) ? frequentCount : 1);
        var td = builder.build();

        // Exact match the frequent term:
        assertEquals(frequentCount, td.estimateNumRowsMatchingExact(encode(frequentValue)));
        assertEquals(frequentCount, td.estimateNumRowsInRange(encode(frequentValue), true, encode(frequentValue), true));

        // A range starting or ending at the frequent term:
        assertEquals(frequentCount, td.estimateNumRowsInRange(encode(frequentValue - 1), false, encode(frequentValue), true));
        assertEquals(frequentCount, td.estimateNumRowsInRange(encode(frequentValue), true, encode(frequentValue + 1), false));

        // A range containing the frequent term:
        assertEquals(frequentCount + 1, td.estimateNumRowsInRange(encode(frequentValue - 1), encode(frequentValue + 1)));
        assertEquals(frequentCount + 3, td.estimateNumRowsInRange(encode(frequentValue - 2), encode(frequentValue + 2)));

        // Ranges not containing the frequent term.
        // Frequencies of terms next to the frequent term must not be affected by the frequent term:
        assertEquals(1, td.estimateNumRowsMatchingExact(encode(frequentValue - 1)));
        assertEquals(1, td.estimateNumRowsMatchingExact(encode(frequentValue + 1)));
        assertEquals(1, td.estimateNumRowsInRange(encode(frequentValue - 2), encode(frequentValue - 1)));
        assertEquals(1, td.estimateNumRowsInRange(encode(frequentValue), encode(frequentValue + 1)));
    }


    @Test
    public void testRangeBoundsAtBucketTerms()
    {
        // A bound that is the term of a bucket gives the same estimate as a bound not in the histogram that converts to
        // the same value: a term that only differs after the first NON_NUMBER_RESOLUTION_BYTES bytes. The first term
        // is left out: a bound before it is before the histogram.
        AbstractType<String> type = UTF8Type.instance;
        var builder = new TermsDistribution.Builder(type, VERSION, 10, 0, SAIUtil.currentVersion());
        for (int i = 0; i < 1000; i++)
            builder.add(encode(String.format("%020d-term", i)), 1 + i % 3);
        var td = builder.build();

        int bucketTerms = 0;
        for (int i = 1; i < 1000; i++)
        {
            ByteComparable term = encode(String.format("%020d-term", i));
            ByteComparable sameValue = encode(String.format("%020d-ter", i));
            if (td.histogram.stream().anyMatch(bucket -> ByteComparable.compare(bucket.term, term, VERSION) == 0))
                bucketTerms++;

            assertEquals(td.estimateNumRowsInRange(null, sameValue), td.estimateNumRowsInRange(null, term));
            assertEquals(td.estimateNumRowsInRange(sameValue, null), td.estimateNumRowsInRange(term, null));
        }
        assertTrue(bucketTerms > 1);

        // With most frequent terms, a bound that is the term of a bucket counts all the rows up to it.
        var withMft = new TermsDistribution.Builder(type, VERSION, 10, 20, SAIUtil.currentVersion());
        long[] cumulativeRowCounts = new long[1000];
        for (int i = 0; i < 1000; i++)
        {
            long rowCount = i % 25 == 0 ? 100 : 1 + i % 3;
            cumulativeRowCounts[i] = (i == 0 ? 0 : cumulativeRowCounts[i - 1]) + rowCount;
            withMft.add(encode(String.format("%020d-term", i)), rowCount);
        }
        td = withMft.build();

        bucketTerms = 0;
        int frequentBucketTerms = 0;
        for (int i = 0; i < 1000; i++)
        {
            ByteComparable term = encode(String.format("%020d-term", i));
            if (td.histogram.stream().noneMatch(bucket -> ByteComparable.compare(bucket.term, term, VERSION) == 0))
                continue;
            bucketTerms++;
            if (td.mostFrequentTerms.containsKey(term))
                frequentBucketTerms++;

            assertEquals(cumulativeRowCounts[i], td.estimateNumRowsInRange(null, term));
            assertEquals(cumulativeRowCounts[999] - cumulativeRowCounts[i], td.estimateNumRowsInRange(term, null));
        }
        assertTrue(bucketTerms > 1);
        assertTrue(frequentBucketTerms > 0);
    }

    @Test
    public void testFractionalBuckets()
    {
        // Test if we get reasonable range estimates when selecting a fraction of a single bucket:

        AbstractType<Double> type = DoubleType.instance;
        var builder = new TermsDistribution.Builder(type, VERSION, 13, 13, SAIUtil.currentVersion());
        var COUNT = 100000;
        for (int i = 0; i < COUNT; i++)
            builder.add(encode((double) i / COUNT), 1);
        var td = builder.build();

        assertEquals(COUNT * 0.5, td.estimateNumRowsInRange(encode(0.0), encode(0.5)), 1);
        assertEquals(COUNT * 0.1, td.estimateNumRowsInRange(encode(0.0), encode(0.1)), 1);
        assertEquals(COUNT * 0.01, td.estimateNumRowsInRange(encode(0.0), encode(0.01)), 1);
        assertEquals(COUNT * 0.001, td.estimateNumRowsInRange(encode(0.0), encode(0.001)), 1);
        assertEquals(COUNT * 0.002, td.estimateNumRowsInRange(encode(0.0), encode(0.002)), 1);
        assertEquals(COUNT * 0.0005, td.estimateNumRowsInRange(encode(0.0), encode(0.0005)), 1);
        assertEquals(COUNT * 0.0002, td.estimateNumRowsInRange(encode(0.0), encode(0.0002)), 1);
        assertEquals(COUNT * 0.0001, td.estimateNumRowsInRange(encode(0.0), encode(0.0001)), 1);
        assertEquals(COUNT * 0.00005, td.estimateNumRowsInRange(encode(0.0), encode(0.00005)), 1);
        assertEquals(COUNT * 0.00002, td.estimateNumRowsInRange(encode(0.0), encode(0.00002)), 1);
        assertEquals(COUNT * 0.00001, td.estimateNumRowsInRange(encode(0.0), encode(0.00001)), 1);

        assertEquals(COUNT * 0.5, td.estimateNumRowsInRange(encode(0.5), encode(1.0)), 1);
        assertEquals(COUNT * 0.1, td.estimateNumRowsInRange(encode(0.5), encode(0.6)), 1);
        assertEquals(COUNT * 0.01, td.estimateNumRowsInRange(encode(0.5), encode(0.51)), 1);
        assertEquals(COUNT * 0.001, td.estimateNumRowsInRange(encode(0.5), encode(0.501)), 1);
        assertEquals(COUNT * 0.002, td.estimateNumRowsInRange(encode(0.5), encode(0.502)), 1);
        assertEquals(COUNT * 0.0005, td.estimateNumRowsInRange(encode(0.5), encode(0.5005)), 1);
        assertEquals(COUNT * 0.0002, td.estimateNumRowsInRange(encode(0.5), encode(0.5002)), 1);
        assertEquals(COUNT * 0.0001, td.estimateNumRowsInRange(encode(0.5), encode(0.5001)), 1);
        assertEquals(COUNT * 0.00005, td.estimateNumRowsInRange(encode(0.5), encode(0.50005)), 1);
        assertEquals(COUNT * 0.00002, td.estimateNumRowsInRange(encode(0.5), encode(0.50002)), 1);
        assertEquals(COUNT * 0.00001, td.estimateNumRowsInRange(encode(0.5), encode(0.50001)), 1);
    }


    @Test
    public void testFractionalBucketsBigInt()
    {
        // Test if we get reasonable range estimates when selecting a fraction of a single bucket:

        AbstractType<BigInteger> type = IntegerType.instance;
        var builder = new TermsDistribution.Builder(type, VERSION, 13, 13, SAIUtil.currentVersion());
        var COUNT = 100000;
        for (int i = 0; i < COUNT; i++)
            builder.add(encodeAsBigInt(i), 1);
        var td = builder.build();

        assertEquals(COUNT * 0.5, td.estimateNumRowsInRange(encodeAsBigInt(0), encodeAsBigInt(COUNT / 2)), 1);
        assertEquals(COUNT * 0.1, td.estimateNumRowsInRange(encodeAsBigInt(0), encodeAsBigInt(COUNT / 10)), 1);
        assertEquals(COUNT * 0.01, td.estimateNumRowsInRange(encodeAsBigInt(0), encodeAsBigInt(COUNT / 100)), 1);
        assertEquals(COUNT * 0.002, td.estimateNumRowsInRange(encodeAsBigInt(0), encodeAsBigInt(COUNT / 500)), 1);
        assertEquals(COUNT * 0.001, td.estimateNumRowsInRange(encodeAsBigInt(0), encodeAsBigInt(COUNT / 1000)), 1);
        assertEquals(COUNT * 0.0005, td.estimateNumRowsInRange(encodeAsBigInt(0), encodeAsBigInt(COUNT / 2000)), 1);
        assertEquals(COUNT * 0.0002, td.estimateNumRowsInRange(encodeAsBigInt(0), encodeAsBigInt(COUNT / 5000)), 1);
        assertEquals(COUNT * 0.0001, td.estimateNumRowsInRange(encodeAsBigInt(0), encodeAsBigInt(COUNT / 10000)), 1);
        assertEquals(COUNT * 0.00005, td.estimateNumRowsInRange(encodeAsBigInt(0), encodeAsBigInt(COUNT / 20000)), 1);
        assertEquals(COUNT * 0.00002, td.estimateNumRowsInRange(encodeAsBigInt(0), encodeAsBigInt(COUNT / 50000)), 1);
        assertEquals(COUNT * 0.00001, td.estimateNumRowsInRange(encodeAsBigInt(0), encodeAsBigInt(COUNT / 100000)), 1);

        assertEquals(COUNT * 0.5, td.estimateNumRowsInRange(encodeAsBigInt(COUNT / 2), encodeAsBigInt(COUNT)), 1);
        assertEquals(COUNT * 0.25, td.estimateNumRowsInRange(encodeAsBigInt(COUNT / 2), encodeAsBigInt(COUNT * 3 / 4)), 1);
    }


    @Test
    public void testFractionalBucketsDecimal()
    {
        // Test if we get reasonable range estimates when selecting a fraction of a single bucket:

        AbstractType<BigDecimal> type = DecimalType.instance;
        var builder = new TermsDistribution.Builder(type, VERSION, 13, 13, SAIUtil.currentVersion());
        var COUNT = 100000;
        for (int i = 0; i < COUNT; i++)
            builder.add(encodeAsDecimal((double) i / COUNT), 1);
        var td = builder.build();

        assertEquals(COUNT * 0.5, td.estimateNumRowsInRange(encodeAsDecimal(0.0), encodeAsDecimal(0.5)), 1);
        assertEquals(COUNT * 0.1, td.estimateNumRowsInRange(encodeAsDecimal(0.0), encodeAsDecimal(0.1)), 1);
        assertEquals(COUNT * 0.01, td.estimateNumRowsInRange(encodeAsDecimal(0.0), encodeAsDecimal(0.01)), 1);
        assertEquals(COUNT * 0.001, td.estimateNumRowsInRange(encodeAsDecimal(0.0), encodeAsDecimal(0.001)), 1);
        assertEquals(COUNT * 0.002, td.estimateNumRowsInRange(encodeAsDecimal(0.0), encodeAsDecimal(0.002)), 1);
        assertEquals(COUNT * 0.0005, td.estimateNumRowsInRange(encodeAsDecimal(0.0), encodeAsDecimal(0.0005)), 1);
        assertEquals(COUNT * 0.0002, td.estimateNumRowsInRange(encodeAsDecimal(0.0), encodeAsDecimal(0.0002)), 1);
        assertEquals(COUNT * 0.0001, td.estimateNumRowsInRange(encodeAsDecimal(0.0), encodeAsDecimal(0.0001)), 1);
        assertEquals(COUNT * 0.00005, td.estimateNumRowsInRange(encodeAsDecimal(0.0), encodeAsDecimal(0.00005)), 1);
        assertEquals(COUNT * 0.00002, td.estimateNumRowsInRange(encodeAsDecimal(0.0), encodeAsDecimal(0.00002)), 1);
        assertEquals(COUNT * 0.00001, td.estimateNumRowsInRange(encodeAsDecimal(0.0), encodeAsDecimal(0.00001)), 1);

        assertEquals(COUNT * 0.5, td.estimateNumRowsInRange(encodeAsDecimal(0.5), encodeAsDecimal(1.0)), 1);
        assertEquals(COUNT * 0.1, td.estimateNumRowsInRange(encodeAsDecimal(0.5), encodeAsDecimal(0.6)), 1);
        assertEquals(COUNT * 0.01, td.estimateNumRowsInRange(encodeAsDecimal(0.5), encodeAsDecimal(0.51)), 1);
        assertEquals(COUNT * 0.001, td.estimateNumRowsInRange(encodeAsDecimal(0.5), encodeAsDecimal(0.501)), 1);
        assertEquals(COUNT * 0.002, td.estimateNumRowsInRange(encodeAsDecimal(0.5), encodeAsDecimal(0.502)), 1);
        assertEquals(COUNT * 0.0005, td.estimateNumRowsInRange(encodeAsDecimal(0.5), encodeAsDecimal(0.5005)), 1);
        assertEquals(COUNT * 0.0002, td.estimateNumRowsInRange(encodeAsDecimal(0.5), encodeAsDecimal(0.5002)), 1);
        assertEquals(COUNT * 0.0001, td.estimateNumRowsInRange(encodeAsDecimal(0.5), encodeAsDecimal(0.5001)), 1);
        assertEquals(COUNT * 0.00005, td.estimateNumRowsInRange(encodeAsDecimal(0.5), encodeAsDecimal(0.50005)), 1);
        assertEquals(COUNT * 0.00002, td.estimateNumRowsInRange(encodeAsDecimal(0.5), encodeAsDecimal(0.50002)), 1);
        assertEquals(COUNT * 0.00001, td.estimateNumRowsInRange(encodeAsDecimal(0.5), encodeAsDecimal(0.50001)), 1);
    }

    @Test
    public void testFractionalBucketsDecimalFarApartExponents()
    {
        // The exact differences of these values overflow a BigInteger.
        AbstractType<BigDecimal> type = DecimalType.instance;
        var builder = new TermsDistribution.Builder(type, VERSION, 13, 13, SAIUtil.currentVersion());
        builder.add(encodeAsDecimal(new BigDecimal("1E-700000000")), 1);
        for (int i = 1; i <= 100; i++)
            builder.add(encodeAsDecimal(BigDecimal.valueOf(i)), 1);
        builder.add(encodeAsDecimal(new BigDecimal("1E+700000000")), 1);
        var td = builder.build();

        assertEquals(100, td.estimateNumRowsInRange(encodeAsDecimal(new BigDecimal("0.5")), encodeAsDecimal(BigDecimal.valueOf(1000))), 10);
    }

    @Test
    public void testFractionalBucketsDecimalLargestDouble()
    {
        // The differences of these values are finite doubles, but exceed Double.MAX_VALUE when rounded to 16 digits.
        AbstractType<BigDecimal> type = DecimalType.instance;
        var builder = new TermsDistribution.Builder(type, VERSION, 13, 13, SAIUtil.currentVersion());
        for (int i = 1; i <= 100; i++)
            builder.add(encodeAsDecimal(BigDecimal.valueOf(i)), 1);
        builder.add(encodeAsDecimal(BigDecimal.valueOf(Double.MAX_VALUE)), 1);
        var td = builder.build();

        assertEquals(101, td.estimateNumRowsInRange(encodeAsDecimal(new BigDecimal("0.5")), encodeAsDecimal(BigDecimal.valueOf(Double.MAX_VALUE))), 10);
    }

    @Test
    public void testFractionalBucketsDecimalTinyTerms()
    {
        // The fractions of the buckets below these terms are smaller than the smallest double.
        AbstractType<BigDecimal> type = DecimalType.instance;
        var builder = new TermsDistribution.Builder(type, VERSION, 13, 13, SAIUtil.currentVersion());
        for (int i = 0; i <= 100; i++)
            builder.add(encodeAsDecimal(BigDecimal.valueOf(i)), 1);
        var td = builder.build();
        assertEquals(50, td.estimateNumRowsInRange(encodeAsDecimal(new BigDecimal("1E-2147483640")), encodeAsDecimal(BigDecimal.valueOf(50))), 1);

        builder = new TermsDistribution.Builder(type, VERSION, 13, 13, SAIUtil.currentVersion());
        builder.add(encodeAsDecimal(BigDecimal.ZERO), 1);
        builder.add(encodeAsDecimal(new BigDecimal("1E+100")), 1);
        td = builder.build();
        assertEquals(0, td.estimateNumRowsInRange(encodeAsDecimal(BigDecimal.ZERO), encodeAsDecimal(new BigDecimal("1E-2147483600"))));
    }

    @Test
    public void testFractionalBucketsDecimalSmallestScale()
    {
        // The differences of these terms have more than 16 digits at a scale close to Integer.MIN_VALUE.
        AbstractType<BigDecimal> type = DecimalType.instance;
        var builder = new TermsDistribution.Builder(type, VERSION, 13, 13, SAIUtil.currentVersion());
        for (int i = 0; i <= 100; i++)
            builder.add(encodeAsDecimal(atSmallestScale(i)), 1);
        var td = builder.build();
        assertEquals(50, td.estimateNumRowsInRange(encodeAsDecimal(atSmallestScale(0)), encodeAsDecimal(atSmallestScale(50))), 1);

        // and from 0, whose scale is far from theirs
        builder = new TermsDistribution.Builder(type, VERSION, 13, 13, SAIUtil.currentVersion());
        builder.add(encodeAsDecimal(BigDecimal.ZERO), 1);
        for (int i = 1; i <= 100; i++)
            builder.add(encodeAsDecimal(atSmallestScale(i)), 1);
        td = builder.build();
        assertEquals(50, td.estimateNumRowsInRange(encodeAsDecimal(BigDecimal.ZERO), encodeAsDecimal(atSmallestScale(50))), 1);
    }

    @Test
    public void testFractionalBucketsDecimalZeroNearScaleLimits()
    {
        // The difference of 0 and 18 nines at the scale Integer.MIN_VALUE + 2 rounds up to the scale Integer.MIN_VALUE.
        AbstractType<BigDecimal> type = DecimalType.instance;
        BigDecimal nines = new BigDecimal(new BigInteger("999999999999999999"), Integer.MIN_VALUE + 2);
        var builder = new TermsDistribution.Builder(type, VERSION, 13, 13, SAIUtil.currentVersion());
        builder.add(encodeAsDecimal(BigDecimal.ZERO), 1);
        builder.add(encodeAsDecimal(nines), 1);
        var td = builder.build();
        assertEquals(0, td.estimateNumRowsInRange(encodeAsDecimal(BigDecimal.ZERO), encodeAsDecimal(new BigDecimal(new BigInteger("500000000000000000"), Integer.MIN_VALUE + 2))));
        assertEquals(1, td.estimateNumRowsInRange(encodeAsDecimal(BigDecimal.ZERO), encodeAsDecimal(nines)));

        // and 0 with decimals at the scale Integer.MAX_VALUE
        BigDecimal two = new BigDecimal(BigInteger.valueOf(2), Integer.MAX_VALUE);
        builder = new TermsDistribution.Builder(type, VERSION, 13, 13, SAIUtil.currentVersion());
        builder.add(encodeAsDecimal(BigDecimal.ZERO), 1);
        builder.add(encodeAsDecimal(two), 1);
        td = builder.build();
        assertEquals(0, td.estimateNumRowsInRange(encodeAsDecimal(BigDecimal.ZERO), encodeAsDecimal(new BigDecimal(BigInteger.ONE, Integer.MAX_VALUE))));
        assertEquals(1, td.estimateNumRowsInRange(encodeAsDecimal(BigDecimal.ZERO), encodeAsDecimal(two)));
    }

    @Test
    public void testFractionalBucketsDecimalLargestScale()
    {
        // The difference of decimals at the scales Integer.MAX_VALUE - 1 and Integer.MAX_VALUE, in a bucket up to 1.
        AbstractType<BigDecimal> type = DecimalType.instance;
        BigDecimal tiny = new BigDecimal(BigInteger.valueOf(2), Integer.MAX_VALUE);
        var builder = new TermsDistribution.Builder(type, VERSION, 13, 13, SAIUtil.currentVersion());
        builder.add(encodeAsDecimal(tiny), 1);
        builder.add(encodeAsDecimal(BigDecimal.ONE), 1);
        var td = builder.build();
        assertEquals(0, td.estimateNumRowsInRange(encodeAsDecimal(tiny), encodeAsDecimal(new BigDecimal(new BigInteger("10000000000000000001"), Integer.MAX_VALUE - 1))));
        assertEquals(1, td.estimateNumRowsInRange(encodeAsDecimal(tiny), encodeAsDecimal(BigDecimal.ONE)));
    }

    @Test
    public void testSerde() throws IOException
    {
        AbstractType<Double> type = DoubleType.instance;
        var builder = new TermsDistribution.Builder(type, VERSION, 10, 10, SAIUtil.currentVersion());
        var COUNT = 100000;
        for (int i = 0; i < COUNT; i++)
            builder.add(encode((double) i / COUNT), 1);
        var td = builder.build();

        try (var out = new ModernResettableByteBuffersIndexOutput(1024, "", SAIUtil.currentVersion()))
        {
            td.write(out);
            var input = out.toArrayCopy();
            var tdCopy = TermsDistribution.read(new ByteArrayIndexInput("", input, ByteOrder.LITTLE_ENDIAN), type);

            assertEquals(td.numPoints, tdCopy.numPoints);
            assertEquals(td.numRows, tdCopy.numRows);
        }
    }

    @Test
    public void testTimestampToBigDecimalPreservesOrder()
    {
        var tpe = TimestampType.instance;
        var format = SAIUtil.currentVersion().onDiskFormat();
        var timestamps = new long[] { Long.MIN_VALUE, -1000000000L, -1L, 0L, 1L, 1000000000L, Long.MAX_VALUE };

        ByteComparable[] encoded = new ByteComparable[timestamps.length];
        BigDecimal[] decimals = new BigDecimal[timestamps.length];

        for (int i = 0; i < timestamps.length; i++)
        {
            encoded[i] = format.encodeForTrie(tpe.decompose(new Date(timestamps[i])), tpe);
            decimals[i] = TermsDistribution.toBigDecimal(encoded[i], tpe, SAIUtil.currentVersion(), VERSION);
        }

        // BigDecimal representaitons should sort the same way as the original timestamps:
        for (int i = 0; i < decimals.length - 1; i++)
        {
            assertTrue(ByteComparable.compare(encoded[i], encoded[i + 1], TypeUtil.BYTE_COMPARABLE_VERSION) < 0);
            assertTrue(decimals[i].compareTo(decimals[i + 1]) < 0);
        }
    }

    @Test
    public void testStringToBigDecimalPreservesOrder()
    {
        var tpe = UTF8Type.instance;
        var format = SAIUtil.currentVersion().onDiskFormat();
        String[] strings = new String[100];
        Random random = new Random(1);
        for (int i = 0; i < strings.length; i++)
        {
            strings[i] = randomString(random);
        }
        Arrays.sort(strings);

        ByteComparable[] encoded = new ByteComparable[strings.length];
        BigDecimal[] decimals = new BigDecimal[strings.length];

        for (int i = 0; i < strings.length; i++)
        {
            encoded[i] = format.encodeForTrie(tpe.decompose(strings[i]), tpe);
            decimals[i] = TermsDistribution.toBigDecimal(encoded[i], tpe, SAIUtil.currentVersion(), VERSION);
        }

        // BigDecimal representations should sort the same way as the original strings:
        for (int i = 0; i < decimals.length - 1; i++)
        {
            assertTrue(ByteComparable.compare(encoded[i], encoded[i + 1], TypeUtil.BYTE_COMPARABLE_VERSION) < 0);
            assertTrue(decimals[i].compareTo(decimals[i + 1]) < 0);
        }
    }

    @Test
    public void testToBigDecimalKeepsTheOrderOfFloatingPointTerms()
    {
        double negativeNaN = Double.longBitsToDouble(0xfff8000000000000L);
        double[] doubles = { negativeNaN, Double.NEGATIVE_INFINITY, -Double.MAX_VALUE, -1.5, -Double.MIN_VALUE, -0.0,
                             0.0, Double.MIN_VALUE, 1.5, Double.MAX_VALUE, Double.POSITIVE_INFINITY, Double.NaN };
        float negativeFloatNaN = Float.intBitsToFloat(0xffc00000);
        float[] floats = { negativeFloatNaN, Float.NEGATIVE_INFINITY, -Float.MAX_VALUE, -1.5f, -Float.MIN_VALUE, -0.0f,
                           0.0f, Float.MIN_VALUE, 1.5f, Float.MAX_VALUE, Float.POSITIVE_INFINITY, Float.NaN };

        List<ByteBuffer> doubleValues = new ArrayList<>();
        for (double d : doubles)
            doubleValues.add(DoubleType.instance.decompose(d));
        List<ByteBuffer> floatValues = new ArrayList<>();
        for (float f : floats)
            floatValues.add(FloatType.instance.decompose(f));

        assertToBigDecimalKeepsTheOrder(DoubleType.instance, doubleValues);
        assertToBigDecimalKeepsTheOrder(ReversedType.getInstance(DoubleType.instance), doubleValues);
        assertToBigDecimalKeepsTheOrder(FloatType.instance, floatValues);
        assertToBigDecimalKeepsTheOrder(ReversedType.getInstance(FloatType.instance), floatValues);

        // Finite values convert to themselves, or to their opposites for a reversed type
        Version version = SAIUtil.currentVersion();
        ByteBuffer value = DoubleType.instance.decompose(-1.5);
        assertEquals(0, new BigDecimal("-1.5").compareTo(toBigDecimal(DoubleType.instance, value, version)));
        assertEquals(0, new BigDecimal("1.5").compareTo(toBigDecimal(ReversedType.getInstance(DoubleType.instance), value, version)));
    }

    // -0.0 and 0.0 are different terms but convert to the same big decimal
    private static void assertToBigDecimalKeepsTheOrder(AbstractType<?> type, List<ByteBuffer> values)
    {
        Version version = SAIUtil.currentVersion();
        List<ByteBuffer> sorted = new ArrayList<>(values);
        sorted.sort((a, b) -> ByteComparable.compare(version.onDiskFormat().encodeForTrie(a, type),
                                                     version.onDiskFormat().encodeForTrie(b, type),
                                                     VERSION));
        BigDecimal previous = null;
        int increases = 0;
        for (ByteBuffer value : sorted)
        {
            BigDecimal decimal = toBigDecimal(type, value, version);
            if (previous != null)
            {
                assertTrue(type + ": " + decimal + " should not be less than " + previous, decimal.compareTo(previous) >= 0);
                if (decimal.compareTo(previous) > 0)
                    increases++;
            }
            previous = decimal;
        }
        assertEquals(type.toString(), values.size() - 2, increases);
    }

    private static BigDecimal toBigDecimal(AbstractType<?> type, ByteBuffer value, Version version)
    {
        return TermsDistribution.toBigDecimal(version.onDiskFormat().encodeForTrie(value, type), type, version, VERSION);
    }

    @Test
    public void testInfiniteAndNaNDoubles()
    {
        // Estimates over a distribution with infinite and NaN values, in buckets of their own and with finite values
        AbstractType<Double> type = DoubleType.instance;
        Version version = SAIUtil.currentVersion();
        double[] specials = { Double.NEGATIVE_INFINITY, -Double.MAX_VALUE, Double.MAX_VALUE, Double.POSITIVE_INFINITY, Double.NaN };
        List<ByteComparable> terms = new ArrayList<>();
        for (double d : specials)
            terms.add(version.onDiskFormat().encodeForTrie(type.decompose(d), type));
        for (int i = 0; i < 1000; i++)
            terms.add(version.onDiskFormat().encodeForTrie(type.decompose((double) i), type));
        terms.sort((a, b) -> ByteComparable.compare(a, b, VERSION));

        var builder = new TermsDistribution.Builder(type, VERSION, 10, 0, version);
        for (ByteComparable term : terms)
            builder.add(term, 1);
        var td = builder.build();

        for (ByteComparable lower : terms)
        {
            for (ByteComparable upper : new ByteComparable[]{ terms.get(0), terms.get(500), terms.get(terms.size() - 2),
                                                              terms.get(terms.size() - 1) })
            {
                long estimate = td.estimateNumRowsInRange(lower, true, upper, true);
                assertTrue(estimate >= 0 && estimate <= terms.size());
            }
            assertTrue(td.estimateNumRowsMatchingExact(lower) >= 0);
        }
        assertEquals(terms.size(), td.estimateNumRowsInRange(null, true, null, true));
    }

    private ByteComparable encode(int value)
    {
        return v -> Int32Type.instance.asComparableBytes(Int32Type.instance.decompose(value), v);
    }

    private ByteComparable encode(String value)
    {
        return SAIUtil.currentVersion().onDiskFormat().encodeForTrie(UTF8Type.instance.decompose(value), UTF8Type.instance);
    }

    private ByteComparable encode(double value)
    {
        return v -> DoubleType.instance.asComparableBytes(DoubleType.instance.decompose(value), v);
    }

    private ByteComparable encodeAsDecimal(double value)
    {
        return encodeAsDecimal(BigDecimal.valueOf(value));
    }

    private ByteComparable encodeAsDecimal(BigDecimal value)
    {
        ByteBuffer raw = DecimalType.instance.decompose(value);
        return v -> TypeUtil.asComparableBytes(TypeUtil.asIndexBytes(raw, DecimalType.instance), DecimalType.instance, v);
    }

    private ByteComparable encodeAsBigInt(long value)
    {
        ByteBuffer raw = IntegerType.instance.decompose(BigInteger.valueOf(value));
        return v -> TypeUtil.asComparableBytes(TypeUtil.asIndexBytes(raw, IntegerType.instance), IntegerType.instance, v);
    }

    /**
     * Returns {@code 100000000000000001 + i * 40000000000000001} at the scale {@code Integer.MIN_VALUE + 1}.
     */
    private static BigDecimal atSmallestScale(int i)
    {
        BigInteger unscaled = BigInteger.valueOf(40000000000000001L).multiply(BigInteger.valueOf(i)).add(BigInteger.valueOf(100000000000000001L));
        return new BigDecimal(unscaled, Integer.MIN_VALUE + 1);
    }
}
