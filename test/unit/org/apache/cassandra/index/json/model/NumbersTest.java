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
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

import com.google.common.base.Strings;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class NumbersTest
{
    private static final int MAX_LENGTH = 100;
    private static final double TWO_TO_63 = 0x1p63;
    private static final BigDecimal MIN_LONG = BigDecimal.valueOf(Long.MIN_VALUE);
    private static final BigDecimal MAX_LONG = BigDecimal.valueOf(Long.MAX_VALUE);

    @Test
    public void testIntegers()
    {
        assertCanonical(0L, "0", "-0", "0.0", "-0.0", "0e5", "0E-5", "-0.000e+7", "0e99999999999", "0e-99999999999");
        assertCanonical(5L, "5", "5.0", "5.000", "5e0", "0.5e1", "50e-1", "5000E-3", "0.0005e+4",
                        "5e0000000000000000000");
        assertCanonical(100L, "100", "1e2", "1E+2", "0.1e3", "100.00", "1e00000000000000000002");
        assertCanonical(-120L, "-120", "-1.2e2", "-12e1", "-120.0");
        // long texts of small integers
        assertCanonical(1L, '1' + Strings.repeat("0", 90) + "e-90", "0." + Strings.repeat("0", 90) + "1e91");
        assertCanonical(1L << 53, "9007199254740992", "9007199254740992.0", "9.007199254740992e15");
        assertCanonical((1L << 53) + 1, "9007199254740993", "9007199254740993.0", "90071992547409930e-1");
        assertCanonical(-(1L << 53) - 1, "-9007199254740993", "-9007199254740993.000");
    }

    @Test
    public void testLimitsOfLong()
    {
        assertCanonical(Long.MAX_VALUE, "9223372036854775807", "9223372036854775807.0", "922337203685477580.7e1");
        assertCanonical(Long.MAX_VALUE - 1, "9223372036854775806");
        assertCanonical(TWO_TO_63, "9223372036854775808", "9223372036854775807.5", "9223372036854775809",
                        "9223372036854775900");
        assertCanonical(Long.MIN_VALUE, "-9223372036854775808", "-9223372036854775808.0",
                        // rounded to -2^63, which is a long
                        "-9223372036854775809", "-9223372036854775808.5", "-9223372036854776832");
        assertCanonical(-0x1.0000000000001p63, "-9223372036854776833");
        assertCanonical(Long.MIN_VALUE + 1, "-9223372036854775807");
        assertCanonical(-0x1.0000000000001p63, "-9223372036854777856");
        assertCanonical(1_000_000_000_000_000_000L, "1e18");
        assertCanonical(1e19, "1e19", "10000000000000000000");
        assertCanonical(-1e19, "-1e19");
        assertCanonical(9999999999999999999d, "9999999999999999999");
    }

    @Test
    public void testDoubles()
    {
        assertCanonical(0.1, "0.1", "1e-1", "0.10", "100e-3");
        assertCanonical(-1.5, "-1.5", "-15e-1");
        assertCanonical(4503599627370495.5, "4503599627370495.5");
        // the digits are not exact in a double, or are above the range of a long
        assertCanonical(1125899906841124.5, "1125899906841124.5");
        assertCanonical(1_000_000_000_000_000_000L, "0.9999999999999999999e18");
        // rounded to an integer, which is a long
        assertCanonical(1L, "0.99999999999999999999", "1.00000000000000000001");
        assertCanonical(1L << 53, "9007199254740992.5");
        assertCanonical((1L << 53) + 2, "9007199254740993.5");
        assertCanonical(1L << 60, "1152921504606847076.5");
    }

    @Test
    public void testLimitsOfDouble()
    {
        assertCanonical(Double.MAX_VALUE, "1.7976931348623157e308", "1.7976931348623158e308");
        assertCanonical(1e308, "1e308", "1" + Strings.repeat("0", 90) + "e218");
        assertCanonical(null, "1.7976931348623159e308", "1e309", "-1e309", "1e400", "-1e400", "1e99999999999",
                        "1e2147483647", "1e2147483648", "1e4294967296", "1e" + Strings.repeat("9", 90));
        assertCanonical(Double.MIN_VALUE, "4.9e-324", "5e-324", "3e-324");
        assertCanonical(-Double.MIN_VALUE, "-5e-324");
        assertCanonical(Double.MIN_NORMAL, "2.2250738585072014e-308");
        assertCanonical(Math.nextDown(Double.MIN_NORMAL), "2.225073858507201e-308");
        // underflow
        assertCanonical(0L, "2e-324", "-2e-324", "1e-400", "-1e-400", "1e-99999999999", "1e-2147483648",
                        "1e-4294967296", "-1e-" + Strings.repeat("9", 90));
    }

    @Test
    public void testLength()
    {
        for (String prefix : List.of("0.", "-1.5e", "1"))
        {
            assertThat(Numbers.canonical(Strings.padEnd(prefix, 99, '0'), 100)).isNotNull();
            assertThat(Numbers.canonical(Strings.padEnd(prefix, 100, '0'), 100)).isNotNull();
            assertThat(Numbers.canonical(Strings.padEnd(prefix, 101, '0'), 100)).isNull();
        }
        // not parsed
        assertThat(Numbers.canonical("123456x", 6)).isNull();
    }

    @Test
    public void testTextIsNotANumber()
    {
        for (String text : List.of("", "-", "+", "+1", "NaN", "Infinity", "-Infinity", "1f", "1d", "0x1p3", " 1", "1 ",
                                   "--1", "1-", ".", ".5", "-.5", "5.", "5.e1", "1.2.3", "1..2", "01", "-01", "00",
                                   "00.5", "e5", "1e", "1e+", "1e-", "1e--1", "1e1.5", "1e1e1", "0e", "0ex",
                                   "1e999999999999x", "\u0661"))
        {
            assertThatThrownBy(() -> Numbers.canonical(text, MAX_LENGTH)).as("'%s'", text)
                                                                         .isInstanceOf(NumberFormatException.class)
                                                                         .hasMessageStartingWith("Not a number");
        }
    }

    @Test
    public void testCanonicalValueOfDouble()
    {
        for (double value : new double[]{ Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY,
                                          Float.NaN, Float.POSITIVE_INFINITY })
            assertThat(Numbers.canonical(value)).as("%s", value).isNull();

        assertThat(Numbers.canonical(0.0)).isEqualTo(0L);
        assertThat(Numbers.canonical(-0.0)).isEqualTo(0L);
        assertThat(Numbers.canonical(5.0)).isEqualTo(5L);
        assertThat(Numbers.canonical(0.1f)).isEqualTo(0.10000000149011612);
        assertThat(Numbers.canonical(0x1p53)).isEqualTo(1L << 53);
        assertThat(Numbers.canonical(TWO_TO_63)).isEqualTo(TWO_TO_63);
        assertThat(Numbers.canonical(-TWO_TO_63)).isEqualTo(Long.MIN_VALUE);
        assertThat(Numbers.canonical(Math.nextDown(-TWO_TO_63))).isEqualTo(Math.nextDown(-TWO_TO_63));
        assertThat(Numbers.canonical(Double.MIN_VALUE)).isEqualTo(Double.MIN_VALUE);
    }

    /**
     * The rule as it is defined, with exact decimals.
     */
    @Test
    public void testRandomNumbersAgainstExactDecimals()
    {
        Random random = new Random(1);
        for (int i = 0; i < 500_000; i++)
        {
            String text = randomNumber(random);
            Number expected = expected(text);
            assertThat(Numbers.canonical(text, 1_000)).as(text).isEqualTo(expected);
        }
    }

    @Test
    public void testOrder()
    {
        List<Number> numbers = numbers(1_500);
        for (Number left : numbers)
        {
            for (Number right : numbers)
            {
                int expected = exact(left).compareTo(exact(right));
                if (Integer.signum(Numbers.compare(left, right)) != expected || left.equals(right) != (expected == 0))
                    throw new AssertionError(left + " and " + right);
            }
        }
        // rounded to 2^60
        Number rounded = Numbers.canonical("1152921504606847076.5", MAX_LENGTH);
        assertThat(Numbers.compare(rounded, (1L << 60) + 50)).isNegative();
        assertThat(Numbers.compare(Long.MAX_VALUE, TWO_TO_63)).isNegative();
        assertThat(Numbers.compare((1L << 53) + 1, 1L << 53)).isPositive();
        assertThat(Numbers.compare(0L, -Double.MIN_VALUE)).isPositive();
    }

    @Test
    public void testLargeLong()
    {
        long limit = 1L << 53;
        for (long value : new long[]{ limit, limit + 1, -limit, -limit - 1, Long.MAX_VALUE, Long.MIN_VALUE })
            assertThat(Numbers.isLargeLong(value)).as("%d", value).isTrue();
        for (Number value : new Number[]{ 0L, limit - 1, 1 - limit, TWO_TO_63, 1e300, 0.5 })
            assertThat(Numbers.isLargeLong(value)).as("%s", value).isFalse();
    }

    @Test
    public void testFloorToDouble()
    {
        for (Number number : numbers(5_000))
        {
            double floor = Numbers.floorToDouble(number);
            assertThat(new BigDecimal(floor)).isLessThanOrEqualTo(exact(number));
            if (floor < Double.MAX_VALUE)
                assertThat(new BigDecimal(Math.nextUp(floor))).isGreaterThan(exact(number));
        }
        assertThat(Numbers.floorToDouble(Long.MAX_VALUE)).isEqualTo(Math.nextDown(TWO_TO_63));
    }

    @Test
    public void testOrderOfTheSortKeys()
    {
        List<Number> numbers = numbers(1_500);
        List<byte[]> keys = new ArrayList<>();
        for (Number number : numbers)
            keys.add(sortKey(number));
        for (int i = 0; i < keys.size(); i++)
        {
            for (int j = 0; j < keys.size(); j++)
            {
                int expected = Integer.signum(Numbers.compare(numbers.get(i), numbers.get(j)));
                if (Integer.signum(Arrays.compareUnsigned(keys.get(i), keys.get(j))) != expected)
                    throw new AssertionError(numbers.get(i) + " and " + numbers.get(j));
            }
        }
    }

    private static void assertCanonical(Number expected, String... texts)
    {
        for (String text : texts)
        {
            assertThat(Numbers.canonical(text, MAX_LENGTH)).as(text).isEqualTo(expected);
            assertThat(expected(text)).as(text).isEqualTo(expected);
        }
    }

    /**
     * @return the canonical values of the numbers around every boundary and of random ones, sorted by their exact value
     */
    static List<Number> numbers(int count)
    {
        List<Number> numbers = new ArrayList<>();
        Random random = new Random(2);
        while (numbers.size() < count)
        {
            Number number = expected(randomNumber(random));
            if (number != null)
                numbers.add(number);
        }
        numbers.sort((left, right) -> exact(left).compareTo(exact(right)));
        return numbers;
    }

    private static final double[] BOUNDARIES = { 0, 1, 0x1p52, 0x1p53, 0x1p60, 0x1p62, 0x1p63, 0x1p64, 1e15, 1e16, 1e18,
                                                 1e19, 1e22, 1e23, 1e308, Double.MAX_VALUE, Double.MIN_NORMAL,
                                                 Double.MIN_VALUE };

    /**
     * @return the text of a number that is not unrepresentable
     */
    static String randomNumberInRange(Random random)
    {
        while (true)
        {
            String text = randomNumber(random);
            if (Numbers.canonical(text, MAX_LENGTH) != null)
                return text;
        }
    }

    static String randomNumber(Random random)
    {
        String text;
        switch (random.nextInt(6))
        {
            case 0:
                text = Long.toString(random.nextLong() >> random.nextInt(Long.SIZE));
                break;
            case 1:
                // an ordinary decimal
                text = BigDecimal.valueOf(random.nextLong() >> random.nextInt(Long.SIZE), random.nextInt(25))
                                 .toPlainString();
                break;
            case 2:
                text = Double.toString(Double.longBitsToDouble(random.nextLong() & ~(1L << 62 >> random.nextInt(3))));
                if (text.equals("NaN") || text.endsWith("Infinity"))
                    text = "0";
                break;
            case 3:
                text = nearBoundary(random);
                break;
            case 4:
                // the middle of two doubles, or next to it
                double value = Math.scalb(1 + random.nextDouble(), random.nextInt(140) - 70);
                BigDecimal middle = new BigDecimal(value).add(new BigDecimal(Math.nextUp(value)))
                                                         .divide(BigDecimal.valueOf(2));
                text = middle.add(BigDecimal.valueOf(random.nextInt(3) - 1, 150)).toString();
                break;
            default:
                text = digits(random, 1 + random.nextInt(40)) + '.' + digits(random, 1 + random.nextInt(40))
                       + 'e' + (random.nextInt(800) - 400);
        }
        return rewritten(random, text);
    }

    private static String nearBoundary(Random random)
    {
        double boundary = BOUNDARIES[random.nextInt(BOUNDARIES.length)];
        for (int i = random.nextInt(4); i > 0; i--)
            boundary = random.nextBoolean() ? Math.nextUp(boundary) : Math.nextDown(boundary);
        BigDecimal number = new BigDecimal(Math.min(boundary, Double.MAX_VALUE));
        if (Math.abs(boundary) >= 1)
            number = number.add(BigDecimal.valueOf(random.nextInt(2_001) - 1_000, random.nextInt(4)));
        else if (random.nextBoolean())
            number = number.multiply(new BigDecimal("1.5"));
        if (random.nextBoolean())
            number = number.negate();
        // the smallest numbers have hundreds of digits
        return number.precision() > 900 ? Double.toString(boundary) : number.toString();
    }

    /**
     * @return the same number, sometimes with zeros added or another exponent
     */
    private static String rewritten(Random random, String text)
    {
        int e = text.toUpperCase().indexOf('E');
        String significand = e < 0 ? text : text.substring(0, e);
        long exponent = e < 0 ? 0 : Long.parseLong(text.substring(e + 1));
        String zeros = Strings.repeat("0", random.nextInt(30));
        switch (random.nextInt(4))
        {
            case 0:
                return significand + (significand.indexOf('.') < 0 ? "." : "") + zeros + "0E" + exponent;
            case 1:
                if (significand.indexOf('.') < 0 && !significand.equals("0"))
                    return significand + zeros + 'e' + (exponent - zeros.length());
                return text;
            case 2:
                return significand + (exponent < 0 ? "e-" : "e+") + zeros + Math.abs(exponent);
            default:
                return text;
        }
    }

    /**
     * @return digits that do not start with a zero
     */
    private static String digits(Random random, int length)
    {
        StringBuilder digits = new StringBuilder();
        digits.append((char) ('1' + random.nextInt(9)));
        for (int i = 1; i < length; i++)
            digits.append((char) ('0' + random.nextInt(10)));
        return digits.toString();
    }

    private static Number expected(String text)
    {
        double nearest = Double.parseDouble(text);
        if (Double.isInfinite(nearest))
            return null;
        if (nearest == 0)
            return 0L;
        if (Math.abs(nearest) >= 1 && Math.abs(nearest) <= TWO_TO_63)
        {
            BigDecimal exact = new BigDecimal(text);
            if (exact.stripTrailingZeros().scale() <= 0 && exact.compareTo(MIN_LONG) >= 0
                && exact.compareTo(MAX_LONG) <= 0)
                return exact.longValueExact();
        }
        if (nearest == Math.rint(nearest) && nearest >= -TWO_TO_63 && nearest < TWO_TO_63)
            return new BigDecimal(nearest).longValueExact();
        return nearest;
    }

    static BigDecimal exact(Number number)
    {
        return number instanceof Long ? new BigDecimal(BigInteger.valueOf((Long) number))
                                      : new BigDecimal((Double) number);
    }

    static byte[] sortKey(Number number)
    {
        return Encodings.numberSortKey(number);
    }
}
