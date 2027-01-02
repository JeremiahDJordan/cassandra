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

package org.apache.cassandra.index.sai.disk.json;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import com.google.common.primitives.Bytes;
import com.google.common.primitives.Ints;

import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.Utf8;
import org.apache.cassandra.index.json.pattern.Grams;

/**
 * The keys of a segment: a byte that puts the document itself before its paths, the path, a byte that no path has, the kind of
 * the entry, and the typed value. A path can go through arrays by {@code [*]}, which stands for all elements, or {@code [0]}. Of a path with {@code [*]} a row can have
 * several values, so they have the kind {@link #ELEMENT}, and the row has one {@link #VALUE} without a typed value to tell that it has the path. In the order of their bytes all entries of a path are together, and its values are in the
 * order in which they are sorted: null, numbers, strings, objects, arrays, UUIDs, object ids, booleans, dates.
 */
public final class SegmentKeys
{
    /** The {@link Grams} of a string at the path or in the array there, if the index has them for the path. */
    static final byte GRAM = 0;
    /** The value at the path. A row has at most one. */
    public static final byte VALUE = 1;
    /** An element of the array at the path, or a value at a path with {@code [*]}. */
    public static final byte ELEMENT = 2;
    /** The length of the array at the path. */
    public static final byte LENGTH = 3;
    /** An object without members at the path. */
    static final byte EMPTY = 4;
    /** Only for a part of a row, at the name of a column or for the document itself: it deletes a value of the column or older values of the row, which another part can have. */
    static final byte DELETION = 5;
    /** After {@link #DELETION}, before the time when something expires. */
    private static final byte EXPIRY = 1;
    /** After {@link #DELETION} at the name of a collection: the part deletes all that older ones have of it, and not only some elements. */
    static final byte OF_ALL = 2;
    /** Somewhat more than an hour in seconds. A year has less than 8000 of them, and a search only reads in vain what expires in the current one. */
    static final int STEP = 1 << 12;
    /** The rows that have the path. The writer of a segment makes it from the values. */
    public static final byte PATH = 6;
    /** The rows with a document that lacks the path, if they aren't more than those that have it. The writer makes it. */
    static final byte MISSING = 7;
    /** Only for the document itself, which has no {@link #EMPTY}: it is over a limit of the walk, so not all of its values have a key. */
    static final byte NOT_WHOLE = EMPTY;
    /** Only for the document of a part of a row, which has no {@link #LENGTH}: it has neither a row marker nor a value that is indexed, so the row may not be there. */
    static final byte NO_VALUE = LENGTH;

    /** Never occurs in UTF-8. */
    static final byte END_OF_PATH = (byte) 0xFF;
    /** After the path of an array, for all of its elements, and before {@link #FIRST} only for the first one. Never occurs in UTF-8 either. */
    static final byte IN_ARRAY = (byte) 0xFE;
    static final byte FIRST = '0';
    private static final String ANY_STEP = ".&*";
    private static final String FIRST_STEP = ".&0";
    static final byte DOCUMENT = 0;
    static final byte MEMBER = 1;
    /** Of a string in a key. Longer strings with the same start have the same key, so the document has to be looked at. */
    public static final int MAX_STRING_BYTES = 128;

    /** The first byte of the typed value of a null, a string, an object and an array. */
    static final byte NULL = Encodings.SORT_NULL;
    static final byte STRING = 0x28;
    static final byte OBJECT = Encodings.SORT_OBJECT;
    static final byte ARRAY = Encodings.SORT_ARRAY;

    private SegmentKeys()
    {
    }

    /**
     * @param path in the form of {@link org.apache.cassandra.index.json.model.EscapedPaths}, empty for the document
     */
    public static byte[] prefix(String path, byte kind)
    {
        byte[] prefix = new byte[3 * path.length() + 3];
        int end = writePath(path, prefix);
        prefix[end] = END_OF_PATH;
        prefix[end + 1] = kind;
        return Arrays.copyOf(prefix, end + 2);
    }

    /**
     * @param path that names no other position in an array than the first and any
     * @param key with three bytes for each character, and one
     * @return the end of the path in the key
     */
    static int writePath(String path, byte[] key)
    {
        key[0] = path.isEmpty() ? DOCUMENT : MEMBER;
        int end = 1;
        int from = 0;
        for (int mark = path.indexOf(".&"); mark >= 0; mark = path.indexOf(".&", mark + 2))
        {
            boolean isAny = isStep(path, mark, ANY_STEP);
            boolean isFirst = !isAny && isStep(path, mark, FIRST_STEP);
            boolean isName = path.startsWith(".&=", mark);
            if (!isAny && !isFirst && !isName)
                continue;
            end = Utf8.write(path, from, isName ? mark + 1 : mark, key, end, key.length);
            if (!isName)
                key[end++] = IN_ARRAY;
            if (isFirst)
                key[end++] = FIRST;
            from = mark + 3;
        }
        return Utf8.write(path, from, path.length(), key, end, key.length);
    }

    private static boolean isStep(String path, int from, String step)
    {
        int end = from + step.length();
        return path.startsWith(step, from) && (end == path.length() || path.charAt(end) == '.');
    }

    /**
     * @return whether a row can have several values at the path
     */
    public static boolean isOfAny(String path)
    {
        for (int step = path.indexOf(ANY_STEP); step >= 0; step = path.indexOf(ANY_STEP, step + 1))
        {
            if (isStep(path, step, ANY_STEP))
                return true;
        }
        return false;
    }

    /**
     * @param prefix as {@link #prefix} gives it
     */
    static boolean isOfAny(byte[] prefix)
    {
        for (int i = 0; i < prefix.length; i++)
        {
            if (prefix[i] == IN_ARRAY && prefix[i + 1] != FIRST)
                return true;
        }
        return false;
    }

    /**
     * @return the {@link #prefix} of the keys for the values at a path
     */
    static byte[] ofValues(String path)
    {
        if (!isOfAny(path))
            return prefix(path, VALUE);
        String array = path.endsWith(ANY_STEP) ? path.substring(0, path.length() - ANY_STEP.length()) : null;
        return prefix(array != null && !isOfAny(array) ? array : path, ELEMENT);
    }

    /**
     * @return the {@link #prefix} of the keys for the elements of the arrays at a path
     */
    static byte[] ofElements(String path)
    {
        return ofValues(path + ANY_STEP);
    }

    /**
     * @return the {@link #prefix} of the keys for patterns, which don't tell in which element of an array a string is
     */
    static byte[] ofGrams(String path)
    {
        return prefix(EscapedPaths.withoutPositions(path), GRAM);
    }

    /**
     * @return the path of {@link #prefix}
     */
    static String path(byte[] prefix)
    {
        StringBuilder path = new StringBuilder();
        int from = 1;
        int end = prefix.length - 2;
        for (int i = from; i < end; i++)
        {
            if (prefix[i] != IN_ARRAY)
                continue;
            boolean isFirst = prefix[i + 1] == FIRST;
            path.append(new String(prefix, from, i - from, StandardCharsets.UTF_8)).append(isFirst ? FIRST_STEP : ANY_STEP);
            i += isFirst ? 1 : 0;
            from = i + 1;
        }
        return path.append(new String(prefix, from, end - from, StandardCharsets.UTF_8)).toString();
    }

    public static byte[] key(String path, byte kind, byte[] typedValue)
    {
        return key(prefix(path, kind), typedValue);
    }

    /**
     * @param prefix as {@link #prefix} gives it
     */
    static byte[] key(byte[] prefix, byte... typedValue)
    {
        byte[] key = Arrays.copyOf(prefix, prefix.length + typedValue.length);
        System.arraycopy(typedValue, 0, key, prefix.length, typedValue.length);
        return key;
    }

    /**
     * Two values are equal if their typed values are, but for strings with the same first {@link #MAX_STRING_BYTES}, and for objects and arrays, which have
     * only their type, as they are all equal in the order. A {@code $binary} and an unrepresentable number are equal to nothing and have the typed value that puts them at their
     * place in the order.
     */
    public static byte[] typedValue(JsonValue value)
    {
        return Encodings.sortKey(value, MAX_STRING_BYTES);
    }

    /**
     * @param sortKey the {@link Encodings#sortKey} of a value with any number of bytes of a string
     */
    public static byte[] cut(byte[] sortKey)
    {
        return sortKey[0] == STRING && sortKey.length > 1 + MAX_STRING_BYTES ? Arrays.copyOf(sortKey, 1 + MAX_STRING_BYTES) : sortKey;
    }

    /**
     * @return whether longer strings can have the same typed value
     */
    public static boolean isCut(byte[] typedValue)
    {
        return typedValue.length == 1 + MAX_STRING_BYTES && typedValue[0] == STRING;
    }

    static byte[] length(int length)
    {
        return new byte[]{ (byte) (length >>> 24), (byte) (length >>> 16), (byte) (length >>> 8), (byte) length };
    }

    /**
     * @param seconds since 1970
     * @return the same for all times in a step
     */
    static byte[] expiry(long seconds)
    {
        return Bytes.concat(new byte[]{ EXPIRY }, length(Ints.saturatedCast(seconds / STEP)));
    }

    static byte kind(byte[] key)
    {
        return key[endOfPath(key, key.length) + 1];
    }

    /**
     * @return where the path in the key ends
     */
    static int endOfPath(byte[] key, int length)
    {
        int i = 0;
        while (i < length && key[i] != END_OF_PATH)
            i++;
        return i;
    }
}
