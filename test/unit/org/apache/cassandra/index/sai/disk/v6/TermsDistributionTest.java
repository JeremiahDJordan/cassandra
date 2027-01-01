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
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.ReversedType;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.ModernResettableByteBuffersIndexOutput;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

import static org.apache.cassandra.db.marshal.ValueGenerator.randomString;
import static org.junit.Assert.*;

public class TermsDistributionTest
{
    static final ByteComparable.Version VERSION = SAIUtil.currentVersion().onOrAfter(Version.JA) ? ByteComparable.Version.OSS50
                                                                                                 : ByteComparable.Version.OSS41;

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
            if (isIn(td.bucketTerms, term))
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
            if (!isIn(td.bucketTerms, term))
                continue;
            bucketTerms++;
            if (isIn(td.mostFrequentTerms, term))
                frequentBucketTerms++;

            assertEquals(cumulativeRowCounts[i], td.estimateNumRowsInRange(null, term));
            assertEquals(cumulativeRowCounts[999] - cumulativeRowCounts[i], td.estimateNumRowsInRange(term, null));
        }
        assertTrue(bucketTerms > 1);
        assertTrue(frequentBucketTerms > 0);
    }

    @Test
    public void testRangeOfTermsWithLongSharedPrefix()
    {
        var builder = new TermsDistribution.Builder(UTF8Type.instance, VERSION, 10, 10, SAIUtil.currentVersion());
        String prefix = "https://www.example.com/a/long/path/";
        for (int i = 0; i < 10000; i++)
            builder.add(encode(prefix + String.format("%05d", i)), 1);
        var td = builder.build();

        assertEquals(100, td.estimateNumRowsInRange(encode(prefix + "02000"), encode(prefix + "02100")), 30);
        assertEquals(3000, td.estimateNumRowsInRange(encode(prefix + "02000"), encode(prefix + "05000")), 100);
        assertEquals(10000, td.estimateNumRowsInRange(encode("https:"), encode("https;")));
    }

    @Test
    public void testRangeWithOtherCharactersThanTheTerms()
    {
        var builder = new TermsDistribution.Builder(UTF8Type.instance, VERSION, 1, 1, SAIUtil.currentVersion());
        builder.add(encode("id-09"), 1);
        for (int i = 0; i < 100; i++)
            builder.add(encode("id-0" + (char) ('A' + i / 10) + i % 10), 1);
        builder.add(encode("id-10"), 1);
        var td = builder.build();

        // in their order
        String[] bounds = { "id-0", "id-09", "id-0A", "id-0A9", "id-0A~", "id-0B", "id-0B ", "id-0B0", "id-0a", "id-1", "id-1 9", "id-10" };
        long previous = 0;
        for (String bound : bounds)
        {
            long rows = td.estimateNumRowsInRange(null, encode(bound));
            assertTrue(bound + ": " + rows + " after " + previous, rows >= previous);
            previous = rows;
        }
    }

    @Test
    public void testFilterOfTerms()
    {
        // unique terms with a random last digit
        Random random = new Random(1);
        var builder = new TermsDistribution.Builder(UTF8Type.instance, VERSION, 128, 1, SAIUtil.currentVersion());
        for (int i = 0; i < 10000; i++)
            builder.add(encode(String.format("%05d", i) + random.nextInt(10)), 1);
        builder.add(encode("99999-3"), 500);
        var td = builder.build();

        assertEquals(1500, td.estimateNumRowsMatching(null, null, term -> endsWith(term, '3')), 500);
        assertEquals(1000, td.estimateNumRowsMatching(null, null, term -> endsWith(term, '4')), 500);
        assertEquals(10500, td.estimateNumRowsMatching(null, null, term -> true));
        assertEquals(1000, td.estimateNumRowsMatching(encode("04000"), encode("05000"), term -> true), 90);
        assertEquals(0, td.estimateNumRowsMatching(encode("999999"), null, term -> true));
        // no known term matches, so it's less than what one of them stands for
        assertEquals(120, td.estimateNumRowsMatching(null, null, term -> false), 50);
    }

    @Test
    public void testFilterOfFrequentTermsOnly()
    {
        var builder = new TermsDistribution.Builder(UTF8Type.instance, VERSION, 128, 128, SAIUtil.currentVersion());
        for (int i = 0; i < 10128; i++)
            builder.add(encode(String.format("%05d", i) + (i % 79 == 0 && i < 128 * 79 ? "1" : "2")), i % 79 == 0 && i < 128 * 79 ? 2 : 1);
        var td = builder.build();

        // only frequent terms match, which are counted
        long rows = td.estimateNumRowsMatching(null, null, term -> endsWith(term, '1'));
        assertTrue("" + rows, rows >= 256 && rows <= 512);
        assertEquals(10000, td.estimateNumRowsMatching(null, null, term -> endsWith(term, '2')));
    }

    private static boolean endsWith(ByteComparable term, char last)
    {
        return UTF8Type.instance.compose(SAIUtil.currentVersion().onDiskFormat().decodeFromTrie(term, UTF8Type.instance)).endsWith(String.valueOf(last));
    }

    private static boolean isIn(TermsDistribution.Terms terms, ByteComparable term)
    {
        for (int i = 0; i < terms.size(); i++)
        {
            if (ByteComparable.compare(terms.get(i), term, VERSION) == 0)
                return true;
        }
        return false;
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
            var tdCopy = TermsDistribution.read(input, ByteOrder.LITTLE_ENDIAN, type);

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

    @Test
    public void testJABigintAndMapEntriesOss50() throws IOException
    {
        for (AbstractType<?> type : new AbstractType<?>[]{ LongType.instance, ReversedType.getInstance(LongType.instance) })
        {
            TermsDistribution.Builder builder = new TermsDistribution.Builder(type, ByteComparable.Version.OSS50, 10, 10, Version.JA);
            List<ByteComparable> terms = new ArrayList<>();
            for (long i = -500L; i < 500L; i++)
                terms.add(Version.JA.onDiskFormat().encodeForTrie(LongType.instance.decompose(i), type));
            terms.sort((a, b) -> ByteComparable.compare(a, b, ByteComparable.Version.OSS50));
            for (ByteComparable term : terms)
                builder.add(term, 1);

            TermsDistribution td = builder.build();
            byte[] serialized;
            try (ModernResettableByteBuffersIndexOutput out = new ModernResettableByteBuffersIndexOutput(1024, "", Version.JA))
            {
                td.write(out);
                serialized = out.toArrayCopy();
            }
            TermsDistribution deserialized = TermsDistribution.read(serialized, ByteOrder.LITTLE_ENDIAN, type);
            ByteComparable boundA = Version.JA.onDiskFormat().encodeForTrie(LongType.instance.decompose(-200L), type);
            ByteComparable boundB = Version.JA.onDiskFormat().encodeForTrie(LongType.instance.decompose(200L), type);
            ByteComparable lower = type.isReversed() ? boundB : boundA;
            ByteComparable upper = type.isReversed() ? boundA : boundB;
            long estimate = deserialized.estimateNumRowsInRange(lower, true, upper, true);
            assertTrue("Unexpected estimate " + estimate + " for " + type, estimate >= 350 && estimate <= 450);
        }

        CompositeType mapEntryType = CompositeType.getInstance(UTF8Type.instance, LongType.instance);
        TermsDistribution.Builder builder = new TermsDistribution.Builder(mapEntryType, ByteComparable.Version.OSS50, 10, 10, Version.JA);
        for (long i = 0; i < 500; i++)
        {
            ByteBuffer entry = mapEntryType.decompose("k", i);
            builder.add(Version.JA.onDiskFormat().encodeForTrie(entry, mapEntryType), 1);
        }
        TermsDistribution td = builder.build();
        byte[] serialized;
        try (ModernResettableByteBuffersIndexOutput out = new ModernResettableByteBuffersIndexOutput(1024, "", Version.JA))
        {
            td.write(out);
            serialized = out.toArrayCopy();
        }
        TermsDistribution deserialized = TermsDistribution.read(serialized, ByteOrder.LITTLE_ENDIAN, mapEntryType);
        ByteComparable lower = Version.JA.onDiskFormat().encodeForTrie(mapEntryType.decompose("k", 100L), mapEntryType);
        ByteComparable upper = Version.JA.onDiskFormat().encodeForTrie(mapEntryType.decompose("k", 300L), mapEntryType);
        long estimate = deserialized.estimateNumRowsInRange(lower, true, upper, true);
        assertTrue("Unexpected map entry estimate " + estimate, estimate >= 160 && estimate <= 240);
    }
}
