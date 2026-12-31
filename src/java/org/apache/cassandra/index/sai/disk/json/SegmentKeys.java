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

import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ContainerValue;
import org.apache.cassandra.index.json.model.TypedValueEncoder;
import org.apache.cassandra.index.json.pattern.Grams;

/**
 * The keys of a segment: a byte that puts the document itself before its paths, the path, a byte that no path has, the kind of
 * the entry, and the typed value. In the order of their bytes all entries of a path are together, and its values are in the
 * order in which they are sorted: null, numbers, strings, objects, arrays, UUIDs, object ids, booleans, dates.
 */
public final class SegmentKeys
{
    /** The {@link Grams} of a string at the path or in the array there, if the index has them for the path. */
    static final byte GRAM = 0;
    /** The value at the path. A row has at most one. */
    public static final byte VALUE = 1;
    /** An element of the array at the path. */
    public static final byte ELEMENT = 2;
    /** The length of the array at the path. */
    public static final byte LENGTH = 3;
    /** An object without members at the path. */
    static final byte EMPTY = 4;
    /** Only for a part of a row, at the name of a column or for the document itself: it deletes a value of the column or older values of the row, which another part can have. */
    static final byte DELETION = 5;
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
    static final byte DOCUMENT = 0;
    static final byte MEMBER = 1;
    /** Of a string in a key. Longer strings with the same start have the same key, so the document has to be looked at. */
    public static final int MAX_STRING_BYTES = 128;

    /** The first byte of the typed value of a null, a string, an object and an array. */
    static final byte NULL = Encodings.SORT_NULL;
    static final byte STRING = 0x28;
    static final byte OBJECT = Encodings.SORT_OBJECT;
    static final byte ARRAY = Encodings.SORT_ARRAY;

    /** Of the hash of an object or an array in another array. The document has to be looked at after a match anyway. */
    private static final int ELEMENT_HASH_BYTES = 8;

    private SegmentKeys()
    {
    }

    /**
     * @param path in the form of {@link org.apache.cassandra.index.json.model.EscapedPaths}, empty for the document
     */
    public static byte[] prefix(String path, byte kind)
    {
        byte[] utf8 = path.getBytes(StandardCharsets.UTF_8);
        byte[] prefix = new byte[utf8.length + 3];
        prefix[0] = utf8.length == 0 ? DOCUMENT : MEMBER;
        System.arraycopy(utf8, 0, prefix, 1, utf8.length);
        prefix[utf8.length + 1] = END_OF_PATH;
        prefix[utf8.length + 2] = kind;
        return prefix;
    }

    /**
     * @return the path of {@link #prefix}
     */
    static String path(byte[] prefix)
    {
        return new String(prefix, 1, prefix.length - 3, StandardCharsets.UTF_8);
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
     * The typed value of an element of an array, which has the start of a hash of the content if it is an object or an array.
     */
    static byte[] elementValue(JsonValue value)
    {
        return value.isContainer() ? TypedValueEncoder.containerHash((ContainerValue) value, ELEMENT_HASH_BYTES) : typedValue(value);
    }

    /**
     * @param sortKey the {@link Encodings#sortKey} of a value with any number of bytes of a string
     */
    public static byte[] cut(byte[] sortKey)
    {
        return sortKey[0] == STRING && sortKey.length > 1 + MAX_STRING_BYTES ? Arrays.copyOf(sortKey, 1 + MAX_STRING_BYTES) : sortKey;
    }

    /**
     * @return whether longer strings, or other containers in an array, can have the same typed value
     */
    public static boolean isCut(byte[] typedValue)
    {
        return typedValue.length == 1 + MAX_STRING_BYTES && typedValue[0] == STRING
               || typedValue.length == 1 + ELEMENT_HASH_BYTES && TypedValueEncoder.isContainerHash(typedValue);
    }

    static byte[] length(int length)
    {
        return new byte[]{ (byte) (length >>> 24), (byte) (length >>> 16), (byte) (length >>> 8), (byte) length };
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
