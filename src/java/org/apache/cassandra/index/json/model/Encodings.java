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

import java.util.Arrays;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.model.JsonValue.BooleanValue;
import org.apache.cassandra.index.json.model.JsonValue.DateValue;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectIdValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.model.JsonValue.TypedValue;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.lucene.util.NumericUtils;

/**
 * The bytes of the sort keys of the index, ordered as unsigned bytes with big-endian numbers.
 */
public final class Encodings
{
    /** The bytes of a hash: the first ones of the SHA-256. */
    public static final int HASH_LENGTH = 16;

    public static final byte SORT_MISSING = 0x10;
    public static final byte SORT_NULL = 0x18;
    private static final byte SORT_NUMBER = 0x20;
    private static final byte SORT_STRING = 0x28;
    public static final byte SORT_OBJECT = 0x30;
    public static final byte SORT_ARRAY = 0x38;
    private static final byte SORT_UUID = 0x3C;
    private static final byte SORT_OBJECT_ID = 0x3E;
    private static final byte SORT_BOOLEAN = 0x40;
    private static final byte SORT_DATE = 0x48;
    // only of columns
    private static final byte SORT_INET = 0x4A;
    private static final byte SORT_DAY = 0x4B;
    private static final byte SORT_TIME = 0x4C;
    /** After the values of all types. */
    public static final byte SORT_MISSING_LAST = 0x50;
    /** In the place of the number, above that of every {@code double}. */
    private static final long SORT_UNREPRESENTABLE = -1L;

    private Encodings()
    {
    }

    /** Values that sort with absent paths when the field has a missing option. */
    public static boolean hasNoOrder(byte type)
    {
        return type == SORT_NULL || type == SORT_OBJECT || type == SORT_ARRAY;
    }

    /**
     * The key by which a value is sorted: missing, null, numbers, strings, objects, arrays, UUIDs, object ids,
     * booleans, dates. Numbers have the order of {@link Numbers#compare}, with the unrepresentable ones after all the others,
     * object ids that of their text, and UUIDs and the values that only columns have that of their type in CQL.
     *
     * @param value {@code null} when the path is missing
     * @param maxStringBytes the bytes of a string that are compared
     */
    public static byte[] sortKey(@Nullable JsonValue value, int maxStringBytes)
    {
        if (value == null)
            return new byte[]{ SORT_MISSING };

        switch (value.kind())
        {
            case NULL:
                return new byte[]{ SORT_NULL };
            case NUMBER:
                return numberSortKey(((NumberValue) value).canonical());
            case STRING:
                return stringSortKey(((TextValue) value).text(), maxStringBytes);
            // no filter can name a $binary, which sorts as the object it is written as
            case BINARY:
            case OBJECT:
                return new byte[]{ SORT_OBJECT };
            case ARRAY:
                return new byte[]{ SORT_ARRAY };
            case UUID:
                return sortKeyOf(SORT_UUID, ((TypedValue) value).comparableBytes());
            case INET:
                return sortKeyOf(SORT_INET, ((TypedValue) value).comparableBytes());
            case DAY:
                return sortKeyOf(SORT_DAY, ((TypedValue) value).comparableBytes());
            case TIME:
                return sortKeyOf(SORT_TIME, ((TypedValue) value).comparableBytes());
            case OBJECT_ID:
                return sortKeyOf(SORT_OBJECT_ID, ((ObjectIdValue) value).bytes());
            case BOOLEAN:
                return booleanSortKey(((BooleanValue) value).value());
            case DATE:
                return dateSortKey(((DateValue) value).millis());
            default:
                throw new IllegalArgumentException("Unknown kind of value: " + value.kind());
        }
    }

    /**
     * The {@link #sortKey} of a number.
     *
     * @param canonical a canonical value of {@link Numbers}, {@code null} for an unrepresentable number
     */
    public static byte[] numberSortKey(@Nullable Number canonical)
    {
        if (canonical == null)
            return tagged(SORT_NUMBER, SORT_UNREPRESENTABLE);

        // rounded down: the nearest double of the largest long is 2^63, so both would have the same first bytes, and
        // the long would be sorted after 2^63
        byte[] key = tagged(SORT_NUMBER, sortable(Numbers.floorToDouble(canonical)));
        if (!Numbers.isLargeLong(canonical))
            return key;
        int length = key.length;
        key = Arrays.copyOf(key, length + Long.BYTES);
        ByteArrayUtil.putLong(key, length, sortable((long) canonical));
        return key;
    }

    /**
     * The {@link #sortKey} of a string.
     *
     * @param maxBytes the bytes of the string that are compared
     */
    public static byte[] stringSortKey(String string, int maxBytes)
    {
        byte[] key = new byte[1 + Utf8.length(string, maxBytes)];
        Utf8.write(string, 0, string.length(), key, 1, key.length);
        key[0] = SORT_STRING;
        return key;
    }

    /**
     * The {@link #sortKey} of a string given by its bytes, which may not be well-formed UTF-8.
     */
    public static byte[] stringSortKey(byte[] utf8, int maxBytes)
    {
        int length = Math.min(utf8.length, maxBytes);
        byte[] key = new byte[1 + length];
        key[0] = SORT_STRING;
        System.arraycopy(utf8, 0, key, 1, length);
        return key;
    }

    private static byte[] sortKeyOf(byte tag, byte[] bytes)
    {
        byte[] key = new byte[1 + bytes.length];
        key[0] = tag;
        System.arraycopy(bytes, 0, key, 1, bytes.length);
        return key;
    }

    /**
     * The {@link #sortKey} of a boolean.
     */
    public static byte[] booleanSortKey(boolean value)
    {
        return new byte[]{ SORT_BOOLEAN, booleanByte(value) };
    }

    /**
     * The {@link #sortKey} of a date.
     */
    public static byte[] dateSortKey(long millis)
    {
        return tagged(SORT_DATE, sortable(millis));
    }

    private static byte[] tagged(byte tag, long value)
    {
        byte[] bytes = new byte[1 + Long.BYTES];
        bytes[0] = tag;
        ByteArrayUtil.putLong(bytes, 1, value);
        return bytes;
    }

    static byte booleanByte(boolean value)
    {
        return (byte) (value ? 1 : 0);
    }

    /**
     * @return the bits that have, as unsigned bytes, the order of the numbers
     */
    static long sortable(long value)
    {
        return value ^ Long.MIN_VALUE;
    }

    /**
     * @return the bits that have, as unsigned bytes, the order of the numbers
     */
    static long sortable(double value)
    {
        return sortable(NumericUtils.doubleToSortableLong(value));
    }
}
