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

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;

import org.apache.cassandra.index.json.model.JsonValue.BooleanValue;
import org.apache.cassandra.index.json.model.JsonValue.ContainerValue;
import org.apache.cassandra.index.json.model.JsonValue.DateValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectIdValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.model.JsonValue.TypedValue;
import org.apache.cassandra.utils.ByteArrayUtil;

import static com.google.common.base.Preconditions.checkArgument;

/**
 * The tagged SHA-256 hash of a container value. Equal containers have the same bytes, and different ones have different
 * bytes up to hash collisions. Unrepresentable numbers inside a container are hashed by their text.
 * <p>
 * The hash of an array or an object is kept in the value, so all the hashes of a document cost one pass, whatever the
 * order in which they are asked for.
 */
public final class TypedValueEncoder
{
    private static final byte NULL = 0x10;
    private static final byte BOOLEAN = 0x20;
    private static final byte LONG = 0x30;
    private static final byte DOUBLE = 0x31;
    /** In hashes only. */
    private static final byte UNREPRESENTABLE = 0x3F;
    private static final byte DATE = 0x40;
    private static final byte UUID_BYTES = 0x48;
    private static final byte INET = 0x49;
    private static final byte DAY = 0x4A;
    private static final byte TIME = 0x4B;
    private static final byte OBJECT_ID = 0x4C;
    private static final byte STRING = 0x50;
    private static final byte ARRAY = 0x60;
    private static final byte OBJECT = 0x61;

    private static final int INITIAL_NESTING = 16;

    private TypedValueEncoder()
    {
    }

    /**
     * @return the tag and {@link Encodings#HASH_LENGTH} bytes of the container's hash
     */
    public static byte[] containerHash(ContainerValue container)
    {
        return containerHash(container, Encodings.HASH_LENGTH);
    }

    /**
     * @param hashBytes either 8 or {@link Encodings#HASH_LENGTH}
     * @return the tag and {@code hashBytes} bytes of the container's hash
     */
    public static byte[] containerHash(ContainerValue container, int hashBytes)
    {
        checkArgument(hashBytes == Long.BYTES || hashBytes == Encodings.HASH_LENGTH,
                      "Expected 8 or %s hash bytes, got %s", Encodings.HASH_LENGTH, hashBytes);
        computeHash(container);
        byte[] bytes = new byte[1 + hashBytes];
        bytes[0] = containerTag(container);
        ByteArrayUtil.putLong(bytes, 1, container.hashStart());
        if (hashBytes == Encodings.HASH_LENGTH)
            ByteArrayUtil.putLong(bytes, 1 + Long.BYTES, container.hashEnd());
        return bytes;
    }

    /**
     * @param typedValue of {@link #containerHash} or {@link Encodings#sortKey}
     */
    public static boolean isContainerHash(byte[] typedValue)
    {
        return typedValue[0] == ARRAY || typedValue[0] == OBJECT;
    }

    private static byte tag(Number canonical)
    {
        return canonical instanceof Long ? LONG : DOUBLE;
    }

    private static long sortable(Number canonical)
    {
        return canonical instanceof Long ? Encodings.sortable((long) canonical)
                                         : Encodings.sortable((double) canonical);
    }

    private static byte containerTag(JsonValue value)
    {
        return value.kind() == Kind.ARRAY ? ARRAY : OBJECT;
    }

    /**
     * Sets the hash of the container, unless it is set. It needs those of the containers in it, so they are computed
     * from the bottom up. Not recursive: see {@link JsonValue}.
     */
    static void computeHash(ContainerValue container)
    {
        if (container.hasHash())
            return;

        ContainerValue[] open = new ContainerValue[INITIAL_NESTING];
        // the position in each open container of the next value to look at
        int[] next = new int[INITIAL_NESTING];
        int depth = 0;
        open[0] = container;
        while (depth >= 0)
        {
            ContainerValue current = open[depth];
            int position = nextWithoutHash(current, next[depth]);
            if (position == current.size())
            {
                hashContent(current);
                depth--;
                continue;
            }

            next[depth] = position + 1;
            depth++;
            if (depth == open.length)
            {
                open = Arrays.copyOf(open, 2 * depth);
                next = Arrays.copyOf(next, 2 * depth);
            }
            open[depth] = (ContainerValue) current.value(position);
            next[depth] = 0;
        }
    }

    /**
     * @return the first position from the given one of a container whose hash is not set, or the size
     */
    private static int nextWithoutHash(ContainerValue container, int position)
    {
        int size = container.size();
        while (position < size)
        {
            JsonValue value = container.value(position);
            if (value.isContainer() && !((ContainerValue) value).hasHash())
                break;
            position++;
        }
        return position;
    }

    /**
     * The length goes before everything of variable length, so two contents that differ have different bytes.
     */
    private static void hashContent(ContainerValue container)
    {
        boolean isObject = container.kind() == Kind.OBJECT;
        int size = container.size();
        Hasher hasher = Hashing.sha256().newHasher().putByte(containerTag(container));
        putInt(hasher, size);
        for (int i = 0; i < size; i++)
        {
            if (isObject)
                putString(hasher, ((ObjectValue) container).name(i));
            putValue(hasher, container.value(i));
        }
        byte[] digest = hasher.hash().asBytes();
        container.setHash(ByteArrayUtil.getLong(digest, 0), ByteArrayUtil.getLong(digest, Long.BYTES));
    }

    /**
     * Inside a hash a {@code $binary} is the object it is written as.
     */
    private static void putBinary(Hasher hasher, String text)
    {
        Hasher object = Hashing.sha256().newHasher().putByte(OBJECT);
        putInt(object, 1);
        putString(object, SpecialNames.BINARY);
        putString(object.putByte(STRING), text);
        hasher.putByte(OBJECT).putBytes(object.hash().asBytes(), 0, Encodings.HASH_LENGTH);
    }

    /**
     * As the typed value, but with strings in full.
     */
    private static void putValue(Hasher hasher, JsonValue value)
    {
        switch (value.kind())
        {
            case NULL:
                hasher.putByte(NULL);
                break;
            case BOOLEAN:
                hasher.putByte(BOOLEAN).putByte(Encodings.booleanByte(((BooleanValue) value).value()));
                break;
            case NUMBER:
                Number canonical = ((NumberValue) value).canonical();
                if (canonical == null)
                    putString(hasher.putByte(UNREPRESENTABLE), ((NumberValue) value).text());
                else
                    putLong(hasher.putByte(tag(canonical)), sortable(canonical));
                break;
            case DATE:
                putLong(hasher.putByte(DATE), Encodings.sortable(((DateValue) value).millis()));
                break;
            case UUID:
                hasher.putByte(UUID_BYTES).putBytes(((TypedValue) value).comparableBytes());
                break;
            case INET:
                hasher.putByte(INET).putBytes(((TypedValue) value).comparableBytes());
                break;
            case DAY:
                hasher.putByte(DAY).putBytes(((TypedValue) value).comparableBytes());
                break;
            case TIME:
                hasher.putByte(TIME).putBytes(((TypedValue) value).comparableBytes());
                break;
            case OBJECT_ID:
                hasher.putByte(OBJECT_ID).putBytes(((ObjectIdValue) value).bytes());
                break;
            case STRING:
                putString(hasher.putByte(STRING), ((TextValue) value).text());
                break;
            case BINARY:
                putBinary(hasher, ((TextValue) value).text());
                break;
            case ARRAY:
            case OBJECT:
                ContainerValue container = (ContainerValue) value;
                putLong(hasher.putByte(containerTag(value)), container.hashStart());
                putLong(hasher, container.hashEnd());
                break;
            default:
                throw new IllegalArgumentException("Unknown kind of value: " + value.kind());
        }
    }

    private static void putInt(Hasher hasher, int value)
    {
        // Guava's Hasher writes primitives little-endian, while our hash format is big-endian.
        hasher.putInt(Integer.reverseBytes(value));
    }

    private static void putLong(Hasher hasher, long value)
    {
        hasher.putLong(Long.reverseBytes(value));
    }

    private static void putString(Hasher hasher, String string)
    {
        byte[] utf8 = string.getBytes(StandardCharsets.UTF_8);
        putInt(hasher, utf8.length);
        hasher.putBytes(utf8);
    }
}
