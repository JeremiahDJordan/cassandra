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
import java.math.MathContext;
import java.math.RoundingMode;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.PriorityQueue;
import java.util.function.Predicate;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import javax.annotation.concurrent.Immutable;
import javax.annotation.concurrent.NotThreadSafe;
import javax.annotation.concurrent.ThreadSafe;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.NumberType;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.io.IndexInput;
import org.apache.cassandra.index.sai.disk.io.IndexOutput;
import org.apache.cassandra.index.sai.disk.oldlucene.ByteArrayIndexInput;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;

/**
 * Approximates a statistical distribution of term values in a sstable index segment.
 * It is used to quickly estimate how many rows match a given term value or a range of values,
 * without performing the search using the index (which would be more costly).
 * <p>
 * Comprises a histogram and a most frequent term table.
 * <p>
 * To build instances of this class, use the nested {@link Builder} class.
 *
 * @see SegmentMetadata
 */
@ThreadSafe
@Immutable
public class TermsDistribution
{
    // Big decimals whose scales are at most this far apart are subtracted exactly: their difference then has at most
    // this many more digits than the longest of them, plus one.
    private static final int MAX_EXACT_SUBTRACTION_SCALE_GAP = 100;

    // How many bytes of a text count after those that it shares with others, about as many as a double can tell apart.
    private static final int TEXT_RESOLUTION_BYTES = 12;

    private static final int MAGIC = 0xd57a75;  // STATS ;)

    public final AbstractType<?> termType;
    public final Version indexVersion;
    public final ByteComparable.Version byteComparableVersion;

    // The highest term of each histogram bucket, and the number of points and rows with this term or a smaller one.
    final Terms bucketTerms;
    private final long[] cumulativePointCounts;
    private final long[] cumulativeRowCounts;

    final Terms mostFrequentTerms;
    private final long[] mostFrequentRowCounts;

    public final long numPoints;
    final long numRows;

    private TermsDistribution(AbstractType<?> termType,
                              Terms bucketTerms,
                              long[] cumulativePointCounts,
                              long[] cumulativeRowCounts,
                              Terms mostFrequentTerms,
                              long[] mostFrequentRowCounts,
                              Version indexVersion,
                              ByteComparable.Version byteComparableVersion)
    {
        this.termType = termType;
        this.indexVersion = indexVersion;
        this.byteComparableVersion = byteComparableVersion;
        this.bucketTerms = bucketTerms;
        this.cumulativePointCounts = cumulativePointCounts;
        this.cumulativeRowCounts = cumulativeRowCounts;
        this.mostFrequentTerms = mostFrequentTerms;
        this.mostFrequentRowCounts = mostFrequentRowCounts;

        this.numRows = cumulativeCount(cumulativeRowCounts, bucketTerms.size() - 1);
        this.numPoints = cumulativeCount(cumulativePointCounts, bucketTerms.size() - 1);
    }

    /**
     * Estimates the number of values equal to the given term.
     *
     * @param term term encoded as byte-comparable the same way as stored by the index on-disk
     */
    public long estimateNumRowsMatchingExact(ByteComparable term)
    {
        byte[] termBytes = term.asByteComparableArray(byteComparableVersion);
        int frequent = mostFrequentTerms.search(termBytes);
        if (frequent >= 0)
            return mostFrequentRowCounts[frequent];

        int bucket = indexOfBucketContaining(bucketTerms.search(termBytes));

        // The histogram buckets include all most frequent terms,
        // but if we're here, we know our term is *not* any of the frequent values.
        // Therefore, we should subtract frequent values to get better precision:
        int firstFrequent = countFrequentTermsUpToBucket(bucket - 1);
        int endFrequent = countFrequentTermsUpToBucket(bucket);

        long points = countInBucket(cumulativePointCounts, bucket) - (endFrequent - firstFrequent);
        long rows = countInBucket(cumulativeRowCounts, bucket) - countFrequentRows(firstFrequent, endFrequent);
        return rows == 0 ? 0 : Math.round((double) rows / points);
    }

    /**
     * Estimates the number of rows with a value in given range.
     * Allows to specify inclusiveness/exclusiveness of bounds.
     * Bounds must be encoded as byte-comparable the same way as stored by the index on-disk.
     */
    public long estimateNumRowsInRange(ByteComparable min, boolean minInclusive, ByteComparable max, boolean maxInclusive)
    {
        long rowCount = estimateNumRowsInRange(min, max);

        if (minInclusive && min != null)
            rowCount += estimateNumRowsMatchingExact(min);
        if (!maxInclusive && max != null)
            rowCount = Math.max(0, rowCount - estimateNumRowsMatchingExact(max));

        return rowCount;
    }

    /**
     * Estimates the number of rows with a value in given range.
     * Bounds must be encoded as byte-comparable the same way as stored by the index on-disk.
     *
     * @param min exclusive minimum bound
     * @param max inclusive maximum bound
     */
    public long estimateNumRowsInRange(ByteComparable min, ByteComparable max)
    {
        long low = (min != null) ? interpolate(min) : 0;
        long high = (max != null) ? interpolate(max) : numRows;
        return Math.max(0, high - low);
    }

    /**
     * Estimates the number of rows with a term in the given range that the filter accepts. The rows of the most frequent
     * terms are counted. For the others, the terms of the histogram that aren't frequent are a sample, or the frequent
     * ones if there are no others.
     *
     * @param min inclusive minimum bound
     * @param max exclusive maximum bound
     */
    public long estimateNumRowsMatching(@Nullable ByteComparable min, @Nullable ByteComparable max, Predicate<ByteComparable> filter)
    {
        long otherRows = estimateNumRowsInRange(min, true, max, false);
        long acceptedRows = 0;
        int sampled = 0;
        int accepted = 0;
        int firstFrequent = mostFrequentTerms.lowerBound(min, 0);
        int endFrequent = mostFrequentTerms.lowerBound(max, mostFrequentTerms.size());
        int acceptedFrequent = 0;
        for (int i = firstFrequent; i < endFrequent; i++)
        {
            otherRows -= mostFrequentRowCounts[i];
            if (filter.test(mostFrequentTerms.get(i)))
            {
                acceptedFrequent++;
                acceptedRows += mostFrequentRowCounts[i];
            }
        }

        int endBucket = bucketTerms.lowerBound(max, bucketTerms.size());
        for (int i = bucketTerms.lowerBound(min, 0); i < endBucket; i++)
        {
            if (mostFrequentTerms.search(bucketTerms.bytes, bucketTerms.starts[i], bucketTerms.ends[i]) >= 0)
                continue;
            sampled++;
            if (filter.test(bucketTerms.get(i)))
                accepted++;
        }
        if (sampled == 0)
        {
            sampled = endFrequent - firstFrequent;
            accepted = acceptedFrequent;
        }
        // if the sample has none, the next term could be the first one
        double share = accepted > 0 ? (double) accepted / sampled : 1.0 / (sampled + 1);
        return acceptedRows + Math.round(Math.max(0, otherRows) * share);
    }

    /**
     * Returns whether the number of rows with the given term is known. This is so for the most frequent terms, for all
     * terms if each one is among these, and for terms before the first one or after the last one.
     */
    public boolean knowsNumRowsMatchingExact(ByteComparable term)
    {
        byte[] termBytes = term.asByteComparableArray(byteComparableVersion);
        if (mostFrequentTerms.size() == numPoints || mostFrequentTerms.search(termBytes) >= 0)
            return true;

        int bucket = indexOfBucketContaining(bucketTerms.search(termBytes));
        return bucket < 0 || bucket == bucketTerms.size();
    }

    /**
     * Returns the cumulative row count for given term
     * by linear interpolation of two adjacent histogram buckets.
     * <p>
     * The information from the most frequent terms is also included,
     * so if any of the frequent terms are lower or equal to the given term, their
     * row counts will be also added.
     * <p>
     *
     * Example - Let's assume the following histogram:
     * <pre>
     * bucket index  | term      |  cumulativePointCount  |  cumulativeRowCount
     * --------------+-----------+------------------------+----------------------
     * -1            |  null     |                     0  |                   0
     *  0            |  "2.0"    |                   100  |               10000
     *  1            |  "3.0"    |                   140  |               20000
     * </pre>
     * The results of calling this function are as follows:
     * <pre>
     * interpolate("1.0") = 0
     * interpolate("1.9") = 0
     * interpolate("2.0") = 10000
     * interpolate("2.5") = 15000
     * interpolate("3.0") = 20000
     * interpolate("4.0") = 20000
     * </pre>
     */
    private long interpolate(@Nonnull ByteComparable term)
    {
        byte[] termBytes = term.asByteComparableArray(byteComparableVersion);
        int searchResult = bucketTerms.search(termBytes);
        int bucket = indexOfBucketContaining(searchResult);

        // A term found in the histogram is the maximum term of its bucket, so the whole bucket is on its left side.
        if (searchResult >= 0 || bucket < 0 || bucket == bucketTerms.size())
            return cumulativeCount(cumulativeRowCounts, bucket);

        // Estimate the fraction of the bucket on the left side of the term.
        // We assume terms are distributed evenly.
        double fraction = TypeUtil.isLiteral(termType)
                          ? fractionOfText(bucketTerms.get(bucket - 1), bucketTerms.get(bucket), termBytes)
                          : fractionOfValues(bucketTerms.get(bucket - 1), bucketTerms.get(bucket), term);
        assert fraction >= 0.0 && fraction <= 1.0: "Invalid fraction value: " + fraction;

        // Total number of points and rows in this bucket:
        long pointCount = countInBucket(cumulativePointCounts, bucket);
        long rowCount = countInBucket(cumulativeRowCounts, bucket);

        // We need those to include precise information about most frequent terms in the calculation.
        // For most frequent terms we know the exact number of rows, so if we're matching any most frequent
        // terms, those will be added at the end to the final row count estimate.
        int firstFrequent = countFrequentTermsUpToBucket(bucket - 1);
        int endFrequent = countFrequentTermsUpToBucket(bucket);
        int endMatchedFrequent = mostFrequentTerms.countUpTo(termBytes, 0, termBytes.length);
        long matchedMftPointCount = endMatchedFrequent - firstFrequent;
        long matchedMftRowCount = countFrequentRows(firstFrequent, endMatchedFrequent);

        // We likely don't have the information on all the points in the MFT table.
        // Compute the average number of rows per point for all the non-MFT points, that is
        // as if all the most frequent terms didn't exist.
        // Then we'll multiply this value by the number of matching non-MFT points to get
        // a reasonable row count estimate for the non-MFT points.
        long nonMftPointCount = pointCount - (endFrequent - firstFrequent);
        long nonMftRowCount = rowCount - countFrequentRows(firstFrequent, endFrequent);
        assert nonMftPointCount >= 0 : "point count cannot be negative";
        assert nonMftRowCount >= 0 : "row count cannot be negative";
        double rowsPerPoint = nonMftPointCount == 0 ? 0.0 : (double) nonMftRowCount / nonMftPointCount;

        // We assume points are distributed evenly; therefore we use total pointCount here:
        double matchedPointCount = fraction * pointCount;

        double matchedNonMftRowCount = Math.max(0.0, matchedPointCount - matchedMftPointCount) * rowsPerPoint;
        double matchedRowCount = matchedNonMftRowCount + matchedMftRowCount;

        return cumulativeRowCounts[bucket - 1] + Math.round(matchedRowCount);
    }

    /**
     * Returns where the term is between the terms of a bucket, 1 if they can't be told apart.
     */
    private double fractionOfValues(ByteComparable min, ByteComparable max, ByteComparable term)
    {
        BigDecimal minValue = toBigDecimal(min);
        BigDecimal maxValue = toBigDecimal(max);
        BigDecimal termValue = toBigDecimal(term).min(maxValue).max(minValue);
        MathContext subtraction = subtractionContext(minValue, maxValue, termValue);
        BigDecimal size = subtract(maxValue, minValue, subtraction);

        // This can theoretically happen if our big decimals have insufficient resolution to distinguish terms.
        return size.signum() <= 0 ? 1.0 : divide(subtract(termValue, minValue, subtraction), size);
    }

    /**
     * Like {@link #fractionOfValues}, but texts often start alike and only use few of the 256 byte values. So this leaves
     * out what the terms of the bucket share and takes the rest as the digits of a number. Its base is the range of their
     * bytes, with all digits, upper or lower case letters if there are some.
     */
    private double fractionOfText(ByteComparable min, ByteComparable max, byte[] term)
    {
        byte[] minBytes = min.asByteComparableArray(byteComparableVersion);
        byte[] maxBytes = max.asByteComparableArray(byteComparableVersion);
        int from = Math.max(0, Arrays.mismatch(minBytes, maxBytes));
        int lowest = 255;
        int highest = 0;
        for (byte[] bytes : new byte[][]{ minBytes, maxBytes })
        {
            for (int i = from; i < Math.min(bytes.length, from + TEXT_RESOLUTION_BYTES); i++)
            {
                lowest = Math.min(lowest, bytes[i] & 0xff);
                highest = Math.max(highest, bytes[i] & 0xff);
            }
        }
        for (String characters : new String[]{ "09", "AZ", "az" })
        {
            if (lowest <= characters.charAt(1) && highest >= characters.charAt(0))
            {
                lowest = Math.min(lowest, characters.charAt(0));
                highest = Math.max(highest, characters.charAt(1));
            }
        }
        double minValue = textValue(minBytes, from, lowest, highest);
        double size = textValue(maxBytes, from, lowest, highest) - minValue;
        return size <= 0 ? 1.0 : Math.max(0.0, Math.min(1.0, (textValue(term, from, lowest, highest) - minValue) / size));
    }

    private static double textValue(byte[] bytes, int from, int lowest, int highest)
    {
        double value = 0;
        double unit = 1;
        for (int i = from; i < Math.min(bytes.length, from + TEXT_RESOLUTION_BYTES); i++)
        {
            int digit = bytes[i] & 0xff;
            // a byte outside of the range is before or after all the texts that go on with one of the range
            if (digit < lowest)
                return value;
            if (digit > highest)
                return value + unit;
            unit /= highest - lowest + 1;
            value += (digit - lowest) * unit;
        }
        return value;
    }

    /**
     * @see #toBigDecimal(ByteComparable, AbstractType, Version, ByteComparable.Version)
     */
    private BigDecimal toBigDecimal(ByteComparable value)
    {
        return toBigDecimal(value, termType, indexVersion, byteComparableVersion);
    }

    /**
     * The number of leading bytes of the byte-comparable representation of a non-number term that
     * {@link #toBigDecimal(ByteComparable, AbstractType, Version, ByteComparable.Version)} takes into account: terms
     * differing only after them convert to the same value.
     */
    public static final int NON_NUMBER_RESOLUTION_BYTES = 20;

    // Infinite and NaN floating point values have no big decimal value: they convert to values beyond those of all the
    // finite ones, in the order of their byte-comparable representations: -NaN < -Infinity < finite < Infinity < NaN
    private static final BigDecimal MAX_FINITE_DOUBLE = new BigDecimal(Double.MAX_VALUE);
    private static final BigDecimal POSITIVE_INFINITY = MAX_FINITE_DOUBLE.multiply(BigDecimal.valueOf(2));
    private static final BigDecimal NEGATIVE_INFINITY = POSITIVE_INFINITY.negate();
    private static final BigDecimal POSITIVE_NAN = MAX_FINITE_DOUBLE.multiply(BigDecimal.valueOf(4));
    private static final BigDecimal NEGATIVE_NAN = POSITIVE_NAN.negate();

    /**
     * Converts the term value stored in the index to a big decimal value, preserving the order of the terms in the
     * index. If the type represents a number, the correspondence is linear (negated for a reversed type; infinite and
     * NaN values convert to values beyond the finite ones).
     * For non-number types, it reinterprets a bytecomparable serialization as a number,
     * so it is not necessarily linear, but still preserves the order; only the first
     * {@link #NON_NUMBER_RESOLUTION_BYTES} bytes are taken into account.
     */
    public static BigDecimal toBigDecimal(ByteComparable value,
                                          AbstractType<?> termType,
                                          Version indexVersion,
                                          ByteComparable.Version byteComparableVersion)
    {
        AbstractType<?> baseType = termType.unwrap();
        if (baseType instanceof NumberType)
        {
            // For numbers we decode the number back to the raw C* representation and then convert it to BigDecimal.
            // The term is encoded with the column type, reversed or not, so it is decoded with it.
            var numberType = (NumberType<?>) baseType;
            var saiEncoded = indexVersion.onDiskFormat().decodeFromTrie(value, termType);
            var raw = TypeUtil.decode(saiEncoded, termType);
            BigDecimal decimal = toBigDecimal(numberType.compose(raw));
            // The terms of a reversed type sort by decreasing value, except those of the types indexed unreversed
            // (varint and decimal, CASSANDRA-20100), whose terms sort by increasing value even on a DESC column
            return termType.isReversed() && !TypeUtil.isIndexedUnreversed(termType) ? decimal.negate() : decimal;
        }

        // For non numbers we just reinterpret the bytecomparable representation as decimal of fixed width.
        // Therefore, we don't need to decode anything.
        byte[] fixedLengthBytes = Arrays.copyOf(ByteSourceInverse.readBytes(value.asComparableBytes(byteComparableVersion)), NON_NUMBER_RESOLUTION_BYTES);
        // Flip the first bit to get a correct order for negative values,
        // because the first bit is interpreted by BigInteger as a sign bit, but bytecomparable interpret all byts as unsigned.
        // By flipping it, we correctly get values starting with 0 bit smaller than the ones starting with 1.
        fixedLengthBytes[0] ^= (byte) 0x80;
        return new BigDecimal(new BigInteger(fixedLengthBytes));
    }

    /**
     * Like {@link #toBigDecimal(ByteComparable, AbstractType, Version, ByteComparable.Version)}, but a non-number value
     * with non-zero bytes after the first {@link #NON_NUMBER_RESOLUTION_BYTES} converts to the next value, so the
     * result is not smaller than the value. Converting an upper bound this way keeps a range whose bounds differ only
     * after the resolution bytes, such as the range of the terms starting with a long prefix, from being empty.
     */
    public static BigDecimal toBigDecimalRoundingUp(ByteComparable value,
                                                    AbstractType<?> termType,
                                                    Version indexVersion,
                                                    ByteComparable.Version byteComparableVersion)
    {
        BigDecimal truncated = toBigDecimal(value, termType, indexVersion, byteComparableVersion);
        if (termType.unwrap() instanceof NumberType)
            return truncated;

        byte[] bytes = ByteSourceInverse.readBytes(value.asComparableBytes(byteComparableVersion));
        for (int i = NON_NUMBER_RESOLUTION_BYTES; i < bytes.length; i++)
        {
            if (bytes[i] != 0)
                return truncated.add(BigDecimal.ONE);
        }
        return truncated;
    }

    /**
     * Returns the context in which to subtract the given big decimals from each other. Big decimals whose scales are
     * close are subtracted exactly. Otherwise, the exact difference would have as many digits as the scales are apart,
     * so it is rounded to the precision of {@link MathContext#DECIMAL64}, or to the greater precision that keeps the
     * scale of the rounded difference within the range of an int. All the differences of an estimate are computed in
     * the same context with {@link #subtract}, so that rounding keeps their order.
     */
    public static MathContext subtractionContext(BigDecimal a, BigDecimal b, BigDecimal c, BigDecimal d)
    {
        long minScale = Math.min(Math.min(a.scale(), b.scale()), Math.min(c.scale(), d.scale()));
        long maxScale = Math.max(Math.max(a.scale(), b.scale()), Math.max(c.scale(), d.scale()));
        if (maxScale - minScale <= MAX_EXACT_SUBTRACTION_SCALE_GAP)
            return MathContext.UNLIMITED;

        long maxExponent = Math.max(Math.max(exponent(a), exponent(b)), Math.max(exponent(c), exponent(d)));

        // A difference is below 10^(maxExponent + 1), so rounding it to this many digits gives it a scale of at least
        // Integer.MIN_VALUE.
        long precision = Math.max(MathContext.DECIMAL64.getPrecision(), maxExponent + 1 + Integer.MIN_VALUE);
        return new MathContext((int) precision, RoundingMode.HALF_EVEN);
    }

    /**
     * @see #subtractionContext(BigDecimal, BigDecimal, BigDecimal, BigDecimal)
     */
    public static MathContext subtractionContext(BigDecimal a, BigDecimal b, BigDecimal c)
    {
        return subtractionContext(a, b, c, c);
    }

    /**
     * Returns the difference of big decimals rounded in a context returned by {@link #subtractionContext}. Unlike
     * {@link BigDecimal#subtract(BigDecimal, MathContext)}, this doesn't fail when an operand is zero and the scale of
     * the rounded difference is far from the zero's, nor on operands whose scales are close to Integer.MAX_VALUE: a
     * zero operand isn't subtracted, and operands whose scales are close are subtracted exactly and then rounded.
     */
    public static BigDecimal subtract(BigDecimal minuend, BigDecimal subtrahend, MathContext mc)
    {
        if (subtrahend.signum() == 0)
            return minuend.round(mc);
        if (minuend.signum() == 0)
            return subtrahend.negate(mc);
        if (Math.abs((long) minuend.scale() - subtrahend.scale()) <= MAX_EXACT_SUBTRACTION_SCALE_GAP)
            return minuend.subtract(subtrahend).round(mc);
        return minuend.subtract(subtrahend, mc);
    }

    /**
     * Divides a non-negative big decimal by a positive one that is not smaller, to the precision of a double. Big
     * decimals are divided rather than doubles: the distances between the values standing for infinite and NaN
     * floating point values, between the largest finite ones, or between decimals with far-apart exponents, overflow
     * a double.
     */
    public static double divide(BigDecimal dividend, BigDecimal divisor)
    {
        // A quotient below 1E-325 is 0 as a double, and dividing big decimals with exponents that far apart can
        // overflow the scale of the quotient.
        if (dividend.signum() == 0 || exponent(divisor) - exponent(dividend) > 325)
            return 0.0;
        return dividend.divide(divisor, MathContext.DECIMAL64).doubleValue();
    }

    /**
     * Returns the exponent {@code e} of the value such that {@code 10^(e-1) <= |value| < 10^e}.
     */
    private static long exponent(BigDecimal value)
    {
        return (long) value.precision() - value.scale();
    }

    /**
     * Converts a number to a big decimal, like {@link DecimalType#toBigDecimal(Number)}, but converts the infinite and
     * NaN floating point values, which have no big decimal value, to values beyond those of all the finite ones.
     */
    private static BigDecimal toBigDecimal(Number number)
    {
        if (number instanceof Double || number instanceof Float)
        {
            double d = number.doubleValue();
            if (Double.isInfinite(d))
                return d > 0 ? POSITIVE_INFINITY : NEGATIVE_INFINITY;
            if (Double.isNaN(d))
            {
                boolean negative = number instanceof Double ? Double.doubleToRawLongBits(d) < 0
                                                            : Float.floatToRawIntBits(number.floatValue()) < 0;
                return negative ? NEGATIVE_NAN : POSITIVE_NAN;
            }
        }
        return DecimalType.instance.toBigDecimal(number);
    }

    /**
     * Returns the index of the lowest bucket whose term is equal or greater than the term searched in the histogram.
     * If the term is lower than the term of the first bucket, returns -1.
     * If the term is higher than the term of the last bucket, returns the number of buckets.
     */
    private static int indexOfBucketContaining(int searchResult)
    {
        return (searchResult >= -1) ? searchResult : -(searchResult + 1);
    }

    /**
     * Returns the cumulative count of the bucket at given index, saturating at the edges: 0 if the index is negative,
     * the count of the last bucket if it is beyond that.
     */
    private static long cumulativeCount(long[] cumulativeCounts, int bucket)
    {
        return bucket < 0 || cumulativeCounts.length == 0 ? 0 : cumulativeCounts[Math.min(bucket, cumulativeCounts.length - 1)];
    }

    private static long countInBucket(long[] cumulativeCounts, int bucket)
    {
        return cumulativeCount(cumulativeCounts, bucket) - cumulativeCount(cumulativeCounts, bucket - 1);
    }

    /**
     * Returns the number of most frequent terms in the bucket at given index and in the buckets before it.
     */
    private int countFrequentTermsUpToBucket(int bucket)
    {
        if (bucket < 0 || bucketTerms.size() == 0)
            return 0;
        int last = Math.min(bucket, bucketTerms.size() - 1);
        return mostFrequentTerms.countUpTo(bucketTerms.bytes, bucketTerms.starts[last], bucketTerms.ends[last]);
    }

    private long countFrequentRows(int first, int end)
    {
        long rows = 0;
        for (int i = first; i < end; i++)
            rows += mostFrequentRowCounts[i];
        return rows;
    }

    public void write(IndexOutput out) throws IOException
    {
        out.writeInt(MAGIC);

        // Reserved for future use.
        // Writing a few zeroes doesn't cost us much, and we could use those for flags or other important
        // stuff in the future, so we can keep backwards compatibility between minor index versions
        out.writeLong(0);
        out.writeLong(0);
        out.writeLong(0);
        out.writeLong(0);

        out.writeString(indexVersion.toString());
        out.writeString(byteComparableVersion.toString());
        out.writeShort((short) bucketTerms.size());
        for (int i = 0; i < bucketTerms.size(); i++)
        {
            bucketTerms.write(i, out);
            out.writeVLong(cumulativePointCounts[i]);
            out.writeVLong(cumulativeRowCounts[i]);
        }
        out.writeShort((short) mostFrequentTerms.size());
        for (int i = 0; i < mostFrequentTerms.size(); i++)
        {
            mostFrequentTerms.write(i, out);
            out.writeVLong(mostFrequentRowCounts[i]);
        }
    }

    /**
     * @param bytes what {@link #write} has written, which the returned object keeps
     */
    public static TermsDistribution read(byte[] bytes, ByteOrder order, AbstractType<?> termType) throws IOException
    {
        IndexInput input = new ByteArrayIndexInput("TermsDistribution", bytes, order);
        long magic = input.readInt();
        if (magic != MAGIC)
            throw new IOException(String.format(
                "Invalid TermsDistribution header. Expected MAGIC = 0x%08x but read 0x%08x instead", MAGIC, magic));

        input.readLong();  // reserved
        input.readLong();  // reserved
        input.readLong();  // reserved
        input.readLong();  // reserved

        Version indexVersion = decodeIndexVersion(input.readString());
        ByteComparable.Version byteComparableVersion = decodeByteComparableVersion(input.readString());

        int bucketCount = input.readShort();
        if (bucketCount < 0)
            throw new IOException("Number of buckets cannot be negative: " + bucketCount);

        Terms bucketTerms = new Terms(byteComparableVersion, bytes, bucketCount);
        long[] cumulativePointCounts = new long[bucketCount];
        long[] cumulativeRowCounts = new long[bucketCount];
        for (int i = 0; i < bucketCount; i++)
        {
            bucketTerms.read(i, input);
            cumulativePointCounts[i] = input.readVLong();
            cumulativeRowCounts[i] = input.readVLong();
        }

        int mostFrequentTermsCount = input.readShort();
        if (mostFrequentTermsCount < 0)
            throw new IOException("Number of most frequent terms cannot be negative: " + mostFrequentTermsCount);

        Terms mostFrequentTerms = new Terms(byteComparableVersion, bytes, mostFrequentTermsCount);
        long[] mostFrequentRowCounts = new long[mostFrequentTermsCount];
        for (int i = 0; i < mostFrequentTermsCount; i++)
        {
            mostFrequentTerms.read(i, input);
            mostFrequentRowCounts[i] = input.readVLong();
        }

        return new TermsDistribution(termType,
                                     bucketTerms, cumulativePointCounts, cumulativeRowCounts,
                                     mostFrequentTerms, mostFrequentRowCounts,
                                     indexVersion, byteComparableVersion);
    }

    private static ByteComparable.Version decodeByteComparableVersion(String versionStr) throws IOException
    {
        try
        {
            return ByteComparable.Version.valueOf(versionStr);
        }
        catch (IllegalArgumentException e)
        {
            throw new IOException("Unrecognized ByteComparable version " + versionStr);
        }
    }

    private static Version decodeIndexVersion(String versionStr) throws IOException
    {
        try
        {
            return Version.parse(versionStr);
        }
        catch (IllegalArgumentException e)
        {
            throw new IOException("Unrecognized index version " + versionStr);
        }
    }


    @NotThreadSafe
    public static class Builder
    {
        final AbstractType<?> termType;
        final Version version;
        final ByteComparable.Version byteComparableVersion;
        final int histogramSize;
        final int mostFrequentTermsTableSize;

        long maxRowsPerBucket;

        List<Bucket> buckets = new ArrayList<>();
        PriorityQueue<Point> mostFrequentTerms = new PriorityQueue<>();

        ByteComparable lastTerm;
        long cumulativePointCount;
        long cumulativeRowCount;

        public Builder(AbstractType<?> termType,
                       ByteComparable.Version byteComparableVersion,
                       int histogramSize,
                       int mostFrequentTermsTableSize,
                       Version version)
        {
            this.termType = termType;
            this.byteComparableVersion = byteComparableVersion;
            this.histogramSize = histogramSize;
            this.mostFrequentTermsTableSize = mostFrequentTermsTableSize;
            this.version = version;

            // Let's start with adding buckets for every point.
            // This will be corrected to a higher value once the histogram gets too large and we'll do shrinking.
            this.maxRowsPerBucket = 1;
        }

        /**
         * Adds a point to the histogram.
         * Terms must be added in ascending order of term values matching the order of the index.
         * Terms must be encoded as byte-comparable, because they are compared lexicographically by unsigned bytes.
         * If the order is not preserved, the behavior is undefined.
         *
         * @param term encoded term
         */
        public void add(ByteComparable term, long rowCount)
        {
            mostFrequentTerms.add(new Point(term, rowCount));
            if (mostFrequentTerms.size() > mostFrequentTermsTableSize)
                mostFrequentTerms.poll();

            cumulativePointCount += 1;
            cumulativeRowCount += rowCount;
            lastTerm = term;

            if (buckets.isEmpty() || cumulativeRowCount > buckets.get(buckets.size() - 1).cumulativeRowCount + maxRowsPerBucket)
            {
                buckets.add(new Bucket(lastTerm, cumulativePointCount, cumulativeRowCount));
                lastTerm = null;

                if (buckets.size() > histogramSize * 2)
                    shrink();
            }
        }

        /**
         * Adds a pre-encoded fixed-length term, copying {@code termBytes} only when the term is kept
         * in the most-frequent table, a histogram bucket, or the final segment bound.
         */
        public void addFixedTerm(byte[] termBytes, int len, long rowCount, boolean isLast)
        {
            boolean keepMft = mostFrequentTermsTableSize > 0
                              && (mostFrequentTerms.size() < mostFrequentTermsTableSize
                                  || rowCount > mostFrequentTerms.peek().rowCount);
            cumulativePointCount += 1;
            cumulativeRowCount += rowCount;
            boolean keepBucket = buckets.isEmpty()
                                 || cumulativeRowCount > buckets.get(buckets.size() - 1).cumulativeRowCount + maxRowsPerBucket;

            ByteComparable term = (keepMft || keepBucket || isLast)
                                  ? ByteComparable.preencoded(byteComparableVersion, Arrays.copyOf(termBytes, len))
                                  : null;
            if (keepMft)
            {
                mostFrequentTerms.add(new Point(term, rowCount));
                if (mostFrequentTerms.size() > mostFrequentTermsTableSize)
                    mostFrequentTerms.poll();
            }

            if (keepBucket)
            {
                buckets.add(new Bucket(term, cumulativePointCount, cumulativeRowCount));
                lastTerm = null;

                if (buckets.size() > histogramSize * 2)
                    shrink();
            }
            else if (isLast)
            {
                lastTerm = term;
            }
        }

        public TermsDistribution build()
        {
            if (lastTerm != null)
                buckets.add(new Bucket(lastTerm, cumulativePointCount, cumulativeRowCount));

            shrink();

            List<ByteComparable> bucketTerms = new ArrayList<>(buckets.size());
            long[] cumulativePointCounts = new long[buckets.size()];
            long[] cumulativeRowCounts = new long[buckets.size()];
            for (int i = 0; i < buckets.size(); i++)
            {
                Bucket bucket = buckets.get(i);
                bucketTerms.add(bucket.term);
                cumulativePointCounts[i] = bucket.cumulativePointCount;
                cumulativeRowCounts[i] = bucket.cumulativeRowCount;
            }

            List<Point> frequentPoints = new ArrayList<>(mostFrequentTerms);
            frequentPoints.sort((p1, p2) -> ByteComparable.compare(p1.term, p2.term, byteComparableVersion));
            List<ByteComparable> frequentTerms = new ArrayList<>(frequentPoints.size());
            long[] frequentRowCounts = new long[frequentPoints.size()];
            for (int i = 0; i < frequentPoints.size(); i++)
            {
                frequentTerms.add(frequentPoints.get(i).term);
                frequentRowCounts[i] = frequentPoints.get(i).rowCount;
            }

            return new TermsDistribution(termType,
                                         Terms.of(byteComparableVersion, bucketTerms), cumulativePointCounts, cumulativeRowCounts,
                                         Terms.of(byteComparableVersion, frequentTerms), frequentRowCounts,
                                         version, byteComparableVersion);
        }

        /**
         * Shrinks the histogram to fit in the histogramSize limit, by removing some points.
         * Tries to keep uniform granulatiry in terms of the number of rows.
         * Runs in O(n) time.
         * Needed because in some cases we don't know the number of points added to the histogram in advance,
         * so we have to build it incrementally.
         */
        private void shrink()
        {
            if (buckets.size() < histogramSize)
                return;

            maxRowsPerBucket = buckets.get(buckets.size() - 1).cumulativeRowCount / histogramSize;
            int targetIndex = 1;
            for (int candidateIndex = 1; candidateIndex < buckets.size(); candidateIndex++)
            {
                Bucket last = buckets.get(targetIndex - 1);
                Bucket candidate = buckets.get(candidateIndex);
                if (candidate.cumulativeRowCount - last.cumulativeRowCount > maxRowsPerBucket || candidateIndex == buckets.size() - 1)
                {
                    buckets.set(targetIndex, candidate);
                    targetIndex++;
                }
            }
            buckets.subList(targetIndex, buckets.size()).clear();
        }
    }

    /**
     * Byte-comparable terms in ascending order that lie in one array.
     */
    static final class Terms
    {
        private final ByteComparable.Version version;
        private final byte[] bytes;
        private final int[] starts;
        private final int[] ends;

        private Terms(ByteComparable.Version version, byte[] bytes, int count)
        {
            this.version = version;
            this.bytes = bytes;
            this.starts = new int[count];
            this.ends = new int[count];
        }

        private static Terms of(ByteComparable.Version version, List<ByteComparable> list)
        {
            byte[][] arrays = new byte[list.size()][];
            int length = 0;
            for (int i = 0; i < arrays.length; i++)
            {
                arrays[i] = list.get(i).asByteComparableArray(version);
                length += arrays[i].length;
            }

            Terms terms = new Terms(version, new byte[length], arrays.length);
            int position = 0;
            for (int i = 0; i < arrays.length; i++)
            {
                System.arraycopy(arrays[i], 0, terms.bytes, position, arrays[i].length);
                terms.starts[i] = position;
                position += arrays[i].length;
                terms.ends[i] = position;
            }
            return terms;
        }

        int size()
        {
            return starts.length;
        }

        ByteComparable get(int index)
        {
            return ByteComparable.preencoded(version, bytes, starts[index], ends[index] - starts[index]);
        }

        /**
         * @return the same as {@link Arrays#binarySearch(Object[], Object)}
         */
        int search(byte[] term)
        {
            return search(term, 0, term.length);
        }

        private int search(byte[] array, int start, int end)
        {
            int low = 0;
            int high = size() - 1;
            while (low <= high)
            {
                int middle = (low + high) >>> 1;
                int cmp = Arrays.compareUnsigned(bytes, starts[middle], ends[middle], array, start, end);
                if (cmp == 0)
                    return middle;
                if (cmp < 0)
                    low = middle + 1;
                else
                    high = middle - 1;
            }
            return -(low + 1);
        }

        /**
         * @return the index of the first term that is not smaller than the given one, or the default without one
         */
        private int lowerBound(@Nullable ByteComparable term, int defaultIndex)
        {
            if (term == null)
                return defaultIndex;
            int index = search(term.asByteComparableArray(version));
            return index >= 0 ? index : -(index + 1);
        }

        /**
         * @return the number of terms that are equal to the given one or smaller
         */
        private int countUpTo(byte[] array, int start, int end)
        {
            int index = search(array, start, end);
            return index >= 0 ? index + 1 : -(index + 1);
        }

        private void write(int index, IndexOutput out) throws IOException
        {
            int length = ends[index] - starts[index];
            out.writeVInt(length);
            out.writeBytes(bytes, starts[index], length);
        }

        /**
         * Finds the next term of the input, which reads the array of this object.
         */
        private void read(int index, IndexInput input) throws IOException
        {
            int length = input.readVInt();
            starts[index] = Math.toIntExact(input.getFilePointer());
            ends[index] = Math.addExact(starts[index], length);
            input.seek(ends[index]);
        }
    }

    /**
     * A histogram bucket - keeps the cumulative point and row counts for all the terms smaller or equal given term.
     */
    @ThreadSafe
    @Immutable
    static class Bucket
    {
        final ByteComparable term;
        final long cumulativePointCount;
        final long cumulativeRowCount;

        Bucket(ByteComparable term, long cumulativePointCount, long cumulativeRowCount)
        {
            this.term = term;
            this.cumulativePointCount = cumulativePointCount;
            this.cumulativeRowCount = cumulativeRowCount;
        }
    }

    /**
     * A helper class for building the most frequent terms queue.
     * Associates the term with the row count and provides a natural ordering by row count.
     */
    static class Point implements Comparable<Point>
    {
        final ByteComparable term;
        final long rowCount;

        Point(ByteComparable term, long rowCount)
        {
            this.term = term;
            this.rowCount = rowCount;
        }

        @Override
        public int compareTo(Point o)
        {
            return Long.compare(rowCount, o.rowCount);
        }
    }

}
