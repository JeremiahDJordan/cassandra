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

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.Map;
import java.util.UUID;
import javax.annotation.Nullable;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;

/**
 * A value of a parsed document. An extended value is one scalar, not the object it is written as.
 * <p>
 * A tree has up to {@link DocumentParser#MAX_NESTING} levels whatever the limits of the index are. That can be too much
 * for the stack of a thread, so <b>code that goes through a whole tree must not be recursive</b>.
 * <p>
 * Values that are equal can be one instance, in one tree or in several. What is kept by instance can depend on the
 * content only, as a hash, and never on the position.
 * <p>
 * Values are immutable. The hash of an array or an object is computed and kept when it is first asked for: several
 * threads can compute it at once, and all of them set the same one.
 */
public abstract class JsonValue
{
    public enum Kind
    {
        NULL, BOOLEAN, NUMBER, STRING, DATE, UUID, INET, DAY, TIME, OBJECT_ID, BINARY, ARRAY, OBJECT
    }

    // no field: a small text can have a very large number of values
    private JsonValue()
    {
    }

    public abstract Kind kind();

    public final boolean isContainer()
    {
        return kind() == Kind.ARRAY || kind() == Kind.OBJECT;
    }

    /**
     * @return the number of elements of an array or of members of an object, 0 for a scalar
     */
    public int size()
    {
        return 0;
    }

    public static final class NullValue extends JsonValue
    {
        static final NullValue INSTANCE = new NullValue();

        private NullValue()
        {
        }

        @Override
        public Kind kind()
        {
            return Kind.NULL;
        }
    }

    public static final class BooleanValue extends JsonValue
    {
        static final BooleanValue TRUE = new BooleanValue(true);
        static final BooleanValue FALSE = new BooleanValue(false);

        private final boolean value;

        private BooleanValue(boolean value)
        {
            this.value = value;
        }

        @Override
        public Kind kind()
        {
            return Kind.BOOLEAN;
        }

        public boolean value()
        {
            return value;
        }
    }

    public static final class NumberValue extends JsonValue
    {
        /** {@code null} when it is the text of the canonical {@link Long} value. */
        @Nullable
        private final String text;
        @Nullable
        private final Number canonical;

        NumberValue(@Nullable String text, @Nullable Number canonical)
        {
            this.text = text;
            this.canonical = canonical;
        }

        @Override
        public Kind kind()
        {
            return Kind.NUMBER;
        }

        /**
         * @return the number as it is written in the document
         */
        public String text()
        {
            return text == null ? canonical.toString() : text;
        }

        /**
         * @return a {@link Long} or a {@link Double}, or {@code null} when the number is unrepresentable
         */
        @Nullable
        public Number canonical()
        {
            return canonical;
        }
    }

    /**
     * A {@link Kind#STRING} or {@link Kind#BINARY}.
     */
    public static final class TextValue extends JsonValue
    {
        private final Kind kind;
        private final String text;

        TextValue(Kind kind, String text)
        {
            this.kind = kind;
            this.text = text;
        }

        @Override
        public Kind kind()
        {
            return kind;
        }

        /**
         * @return the string, well-formed; the base64 text as it is written for a {@code $binary}
         */
        public String text()
        {
            return text;
        }
    }

    /**
     * A value in the byte-comparable form of its CQL type, so in the order of CQL. A document in JSON has only UUIDs of them, whose type is {@code uuid} there.
     */
    public static final class TypedValue extends JsonValue
    {
        private static final ByteComparable.Version VERSION = ByteComparable.Version.OSS50;

        private final Kind kind;
        private final AbstractType<?> type;
        private final byte[] comparableBytes;

        /**
         * @param value not empty
         */
        TypedValue(Kind kind, AbstractType<?> type, ByteBuffer value)
        {
            this.kind = kind;
            this.type = type;
            this.comparableBytes = ByteSourceInverse.readBytes(type.asComparableBytes(value, VERSION));
        }

        static TypedValue of(UUID uuid)
        {
            return new TypedValue(Kind.UUID, UUIDType.instance, UUIDType.instance.decompose(uuid));
        }

        @Override
        public Kind kind()
        {
            return kind;
        }

        public byte[] comparableBytes()
        {
            return comparableBytes;
        }

        /**
         * @return the value as CQL writes it
         */
        public String text()
        {
            return type.getString(type.fromComparableBytes(ByteSource.peekable(ByteSource.preencoded(comparableBytes)), VERSION));
        }
    }

    public static final class ObjectIdValue extends JsonValue
    {
        private final byte[] bytes;

        ObjectIdValue(byte[] bytes)
        {
            this.bytes = bytes;
        }

        @Override
        public Kind kind()
        {
            return Kind.OBJECT_ID;
        }

        /**
         * @return the 12 bytes, which must not be changed
         */
        public byte[] bytes()
        {
            return bytes;
        }
    }

    public static final class DateValue extends JsonValue
    {
        private final long millis;

        DateValue(long millis)
        {
            this.millis = millis;
        }

        @Override
        public Kind kind()
        {
            return Kind.DATE;
        }

        public long millis()
        {
            return millis;
        }
    }

    /**
     * An array or an object. Its hash is kept here and not in a map: it takes 16 bytes, and no other object.
     */
    public abstract static class ContainerValue extends JsonValue
    {
        private static final VarHandle HASH_START;

        static
        {
            try
            {
                HASH_START = MethodHandles.lookup().findVarHandle(ContainerValue.class, "hashStart", long.class);
            }
            catch (ReflectiveOperationException e)
            {
                throw new ExceptionInInitializerError(e);
            }
        }

        private final JsonValue[] values;
        /** 0 until the hash is set, and set after the other half: who sees it also sees the end. */
        private long hashStart;
        private long hashEnd;

        private ContainerValue(JsonValue[] values)
        {
            this.values = values;
        }

        @Override
        public final int size()
        {
            return values.length;
        }

        /**
         * @return the element of the array, or the value of the member of the object
         */
        public final JsonValue value(int position)
        {
            return values[position];
        }

        /**
         * @return false also for a hash that starts with eight zeros, which is computed every time
         */
        final boolean hasHash()
        {
            return hashStart() != 0;
        }

        final void setHash(long start, long end)
        {
            hashEnd = end;
            HASH_START.setRelease(this, start);
        }

        final long hashStart()
        {
            return (long) HASH_START.getAcquire(this);
        }

        /**
         * To be read after the start.
         */
        final long hashEnd()
        {
            return hashEnd;
        }
    }

    public static final class ArrayValue extends ContainerValue
    {
        private static final ArrayValue EMPTY = new ArrayValue(new JsonValue[0]);

        private ArrayValue(JsonValue[] elements)
        {
            super(elements);
        }

        public static ArrayValue of(Collection<JsonValue> elements)
        {
            return elements.isEmpty() ? EMPTY : new ArrayValue(elements.toArray(new JsonValue[0]));
        }

        @Override
        public Kind kind()
        {
            return Kind.ARRAY;
        }

        public JsonValue element(int position)
        {
            return value(position);
        }
    }

    /**
     * The members are in document order; of duplicate members only the last one is kept, at its own position.
     */
    public static final class ObjectValue extends ContainerValue
    {
        /** Objects up to this size are searched member by member. */
        static final int MAX_SCANNED_MEMBERS = 8;

        private static final ObjectValue EMPTY = new ObjectValue(new String[0], new JsonValue[0], null);

        private final String[] names;
        @Nullable
        private final Map<String, JsonValue> membersByName;

        private ObjectValue(String[] names, JsonValue[] values, @Nullable Map<String, JsonValue> membersByName)
        {
            super(values);
            this.names = names;
            this.membersByName = membersByName;
        }

        /**
         * @param members in document order; the map is kept, and must not change
         */
        public static ObjectValue of(Map<String, JsonValue> members)
        {
            if (members.isEmpty())
                return EMPTY;
            return new ObjectValue(members.keySet().toArray(new String[0]),
                                   members.values().toArray(new JsonValue[0]),
                                   members.size() > MAX_SCANNED_MEMBERS ? members : null);
        }

        @Override
        public Kind kind()
        {
            return Kind.OBJECT;
        }

        public String name(int position)
        {
            return names[position];
        }

        /**
         * @return the value of the member, or {@code null} when there is none
         */
        @Nullable
        public JsonValue get(String name)
        {
            if (membersByName != null)
                return membersByName.get(name);
            for (int i = 0; i < names.length; i++)
            {
                if (names[i].equals(name))
                    return value(i);
            }
            return null;
        }
    }
}
