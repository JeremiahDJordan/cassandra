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

import javax.annotation.Nullable;

/**
 * The numbers of the index. A number is a <i>canonical value</i>: a {@link Long}, or a finite {@link Double} that is
 * not an integer in the range of a {@code long}, so never a zero. Two numbers are equal when their canonical values
 * are, by {@link Object#equals}; {@link #compare} is consistent with it.
 */
public final class Numbers
{
    /** The first power of two that is above every {@code long}. */
    static final double TWO_TO_63 = 0x1p63;
    /** The integers up to this magnitude are exact in a {@code double}. */
    private static final long TWO_TO_53 = 1L << 53;

    /** The digits that always fit an unsigned {@code long}. */
    private static final int MAX_DIGITS = 19;
    private static final long[] LONG_POWERS_OF_TEN = new long[MAX_DIGITS];
    /** The powers of ten that are exact in a {@code double}. */
    private static final double[] DOUBLE_POWERS_OF_TEN = { 1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10,
                                                           1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20,
                                                           1e21, 1e22 };
    /** Far beyond what the digits of a number can balance; ten times as much still fits an {@code int}. */
    private static final int HUGE_EXPONENT = 100_000_000;

    static
    {
        long power = 1;
        for (int i = 0; i < LONG_POWERS_OF_TEN.length; i++)
        {
            LONG_POWERS_OF_TEN[i] = power;
            power *= 10;
        }
    }

    private Numbers()
    {
    }

    /**
     * The canonical value of a number: the {@code long} that is exactly equal to it if there is one, else the nearest
     * {@code double}, as a {@code long} when that is an integer in its range.
     *
     * @param text a number in the syntax of JSON; the text of a {@code float} or a {@code double} can be another one,
     * see {@link #canonical(double)}
     * @param maxLength the characters above which a number is unrepresentable; at most a few thousands, because the
     * time can be quadratic in the digits
     * @return {@code null} when the number is unrepresentable: too long, or out of the range of a {@code double}
     * @throws NumberFormatException if the text is not a number in the syntax of JSON, unless it is too long
     */
    @Nullable
    public static Number canonical(String text, int maxLength)
    {
        int length = text.length();
        if (length > maxLength)
            return null;

        boolean isNegative = length > 0 && text.charAt(0) == '-';
        int start = isNegative ? 1 : 0;
        int position = start;
        // the digits from the first to the last that is not zero; their value is right only up to MAX_DIGITS of them
        long significand = 0;
        int first = 0;
        int last = 0;
        int digits = 0;
        int integerDigits = -1;
        for (; position < length; position++)
        {
            char c = text.charAt(position);
            if (c == '.')
            {
                if (integerDigits >= 0)
                    throw notANumber(position);
                integerDigits = digits;
            }
            else if (c == 'e' || c == 'E')
            {
                break;
            }
            else
            {
                checkDigit(c, position);
                digits++;
                if (c != '0')
                {
                    if (last == 0)
                        first = last = digits;
                    if (digits - first < MAX_DIGITS)
                        significand = significand * LONG_POWERS_OF_TEN[digits - last] + (c - '0');
                    last = digits;
                }
            }
        }
        if (digits == 0 || digits == integerDigits)
            throw notANumber(position);
        if (integerDigits < 0)
            integerDigits = digits;
        if (integerDigits == 0 || (integerDigits > 1 && text.charAt(start) == '0'))
            throw notANumber(start);

        // the number is significand * 10^exponent
        int exponent = integerDigits - last + (position < length ? exponent(text, position + 1) : 0);
        if (last == 0)
            return 0L;
        int significantDigits = last - first + 1;
        if (exponent >= 0 && significantDigits + exponent <= MAX_DIGITS)
        {
            // below 10^19, so exact as an unsigned long; -2^63 is left to the double, which is exact
            long magnitude = significand * LONG_POWERS_OF_TEN[exponent];
            if (magnitude >= 0)
                return isNegative ? -magnitude : magnitude;
        }

        if (exponent < 0 && -exponent < DOUBLE_POWERS_OF_TEN.length
            && significantDigits <= MAX_DIGITS && Long.compareUnsigned(significand, TWO_TO_53) <= 0)
        {
            // both are exact, so the division gives the nearest double
            double magnitude = significand / DOUBLE_POWERS_OF_TEN[-exponent];
            return canonical(isNegative ? -magnitude : magnitude);
        }
        return canonical(Double.parseDouble(text));
    }

    /**
     * @return the exponent that starts at the position, or a huge one with the same sign
     */
    private static int exponent(String text, int position)
    {
        boolean isNegative = position < text.length() && text.charAt(position) == '-';
        if (isNegative || (position < text.length() && text.charAt(position) == '+'))
            position++;
        if (position == text.length())
            throw notANumber(position);
        int exponent = 0;
        for (; position < text.length(); position++)
        {
            char c = text.charAt(position);
            checkDigit(c, position);
            if (exponent < HUGE_EXPONENT)
                exponent = exponent * 10 + (c - '0');
        }
        return isNegative ? -exponent : exponent;
    }

    private static void checkDigit(char c, int position)
    {
        if (c < '0' || c > '9')
            throw notANumber(position);
    }

    private static NumberFormatException notANumber(int position)
    {
        return new NumberFormatException("Not a number in the syntax of JSON, at character " + position);
    }

    /**
     * The canonical value of the number that a {@code double}, or a {@code float}, is exactly equal to.
     *
     * @return {@code null} when it is unrepresentable: {@code NaN} or infinite
     */
    @Nullable
    public static Number canonical(double value)
    {
        if (!Double.isFinite(value))
            return null;
        if (value >= -TWO_TO_63 && value < TWO_TO_63)
        {
            long integer = (long) value;
            if (integer == value)
                return integer;
        }
        return value;
    }

    /**
     * The mathematical order of two canonical values, also between a {@code long} and a {@code double}. The infinite ones
     * of a column are around all others, and {@code NaN} is after them. An
     * unrepresentable number is not accepted: it equals nothing, and is outside every range.
     */
    public static int compare(Number left, Number right)
    {
        if (left instanceof Long)
        {
            return right instanceof Long ? Long.compare((Long) left, (Long) right)
                                         : compare((long) left, (double) right);
        }
        return right instanceof Long ? -compare((long) right, (double) left)
                                     : Double.compare((Double) left, (Double) right);
    }

    /**
     * Exact, whereas the conversion of the {@code long} would round it.
     */
    private static int compare(long left, double right)
    {
        if (right >= TWO_TO_63 || Double.isNaN(right))
            return -1;
        if (right < -TWO_TO_63)
            return 1;
        long integerPart = (long) right;
        // the integer part of a double is exact in a double
        return left != integerPart ? Long.compare(left, integerPart) : Double.compare(integerPart, right);
    }

    /**
     * @return whether the canonical value is a {@code long} of magnitude 2^53 or more, which can have the same nearest
     * {@code double} as others
     */
    public static boolean isLargeLong(Number canonical)
    {
        if (!(canonical instanceof Long))
            return false;
        long value = (Long) canonical;
        return value >= TWO_TO_53 || value <= -TWO_TO_53;
    }

    /**
     * @return the largest {@code double} that is not above the canonical value
     */
    public static double floorToDouble(Number canonical)
    {
        double nearest = canonical.doubleValue();
        return canonical instanceof Long && compare((long) canonical, nearest) < 0 ? Math.nextDown(nearest) : nearest;
    }
}
