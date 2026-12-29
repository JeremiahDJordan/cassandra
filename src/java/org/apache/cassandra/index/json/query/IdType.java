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

package org.apache.cassandra.index.json.query;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.Date;
import javax.annotation.Nullable;

import com.google.common.base.CharMatcher;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.BooleanValue;
import org.apache.cassandra.index.json.model.JsonValue.DateValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.model.JsonValue.TypedValue;
import org.apache.cassandra.index.json.model.Numbers;
import org.apache.cassandra.index.json.model.ValuePath;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * The type of {@code _id}, which is that of the only column of the partition key: how a literal gives a key, and which
 * order the keys have.
 */
public final class IdType
{
    /** A longer key cannot be written. */
    static final int MAX_KEY_BYTES = 65_535;

    private static final double DIGITS_PER_BIT = 0.30102;
    private static final CharMatcher HEXADECIMAL = CharMatcher.anyOf("0123456789abcdefABCDEF");

    private final AbstractType<?> type;
    private final String name;
    private final int maxNumberLength;
    /** The kind of the values of an ordered type, else {@code null}. */
    @Nullable
    private final Kind orderedKind;

    /**
     * @param type of the only column of the partition key
     * @param maxNumberLength the characters above which a number is unrepresentable
     */
    public IdType(AbstractType<?> type, int maxNumberLength)
    {
        this.type = type;
        this.name = type.asCQL3Type().toString();
        this.maxNumberLength = maxNumberLength;
        this.orderedKind = orderedKind(name);
    }

    int maxNumberLength()
    {
        return maxNumberLength;
    }

    @Nullable
    private static Kind orderedKind(String name)
    {
        switch (name)
        {
            case "ascii":
            case "text":
                return Kind.STRING;
            case "tinyint":
            case "smallint":
            case "int":
            case "bigint":
            case "varint":
            case "float":
            case "double":
            case "decimal":
                return Kind.NUMBER;
            case "boolean":
                return Kind.BOOLEAN;
            case "timestamp":
                return Kind.DATE;
            default:
                return null;
        }
    }

    /**
     * @return false if keys with equal numbers can have different bytes, as 1.1 and 1.10 or 0.0 and -0.0
     */
    boolean hasOneKeyForEachValue()
    {
        return !name.equals("decimal") && !name.equals("double") && !name.equals("float");
    }

    /**
     * @return whether the index has the order of the keys, so that ranges and sorts are accepted
     */
    public boolean isOrdered()
    {
        return orderedKind != null;
    }

    /**
     * @param key a serialized key that the type accepts, not empty; its position is not changed
     * @return the value that has the order of the key, or {@code null} when the type is not ordered
     */
    @Nullable
    public IdValue value(ByteBuffer key)
    {
        return orderedKind == null ? null : new IdValue(orderedKind, orderedValue(key.duplicate()));
    }

    @Nullable
    private Object orderedValue(ByteBuffer key)
    {
        switch (name)
        {
            // the types accept some bytes that are not well-formed UTF-8 and have no string
            case "ascii":
            case "text":
                return ByteBufferUtil.getArray(key);
            // the type accepts a scale without digits, which is no number
            case "decimal":
                if (key.remaining() <= Integer.BYTES)
                    return null;
                break;
            default:
                break;
        }

        Object value = type.compose(key);
        switch (name)
        {
            case "timestamp":
                return ((Date) value).getTime();
            case "float":
            case "double":
                return Numbers.canonical(((Number) value).doubleValue());
            case "varint":
                return canonical((BigInteger) value, value);
            case "decimal":
                return canonical(((BigDecimal) value).unscaledValue(), value);
            default:
                return value instanceof Number ? (Object) ((Number) value).longValue() : value;
        }
    }

    /**
     * @param digits the digits of the number, whose text is not computed when it is certainly too long: a key can have
     * more than 100,000
     */
    @Nullable
    private Number canonical(BigInteger digits, Object number)
    {
        if ((digits.bitLength() - 1) * DIGITS_PER_BIT > maxNumberLength)
            return null;
        return Numbers.canonical(number.toString(), maxNumberLength);
    }

    /**
     * @param path the place of the literal in the expression
     * @return the serialized key, which is empty when no key can be equal to the literal
     */
    ByteBuffer key(JsonValue literal, ValuePath path) throws InvalidExpressionException
    {
        ByteBuffer key;
        try
        {
            key = convert(literal);
            // a blob in the constant is not checked by the type that it is given for
            if (key != null && key.hasRemaining())
                type.validate(key);
        }
        catch (RuntimeException e)
        {
            // the types and the parser of CQL have several exceptions, all with the literal in the message
            key = null;
        }
        if (key == null)
            throw InvalidExpressionException.at(path, "Not a value of the partition key, of type " + name);
        if (key.remaining() > MAX_KEY_BYTES)
            throw InvalidExpressionException.at(path, "Partition key of " + key.remaining() + " bytes, more than " +
                                                      MAX_KEY_BYTES);
        return key;
    }

    /**
     * @return the bound of a range, as the value of the key that the literal gives
     */
    IdValue bound(JsonValue literal, ValuePath path) throws InvalidExpressionException
    {
        if (!isOrdered())
            throw InvalidExpressionException.at(path, "Partition keys of type " + name + " have no order: only " +
                                                      "equality is accepted");
        ByteBuffer key = key(literal, path);
        // the text of such a key can be longer than that of the literal, and too long
        if (name.equals("varint") || name.equals("decimal"))
            return new IdValue(Kind.NUMBER, ((NumberValue) literal).canonical());
        IdValue bound = value(key);
        // keys that aren't finite are in no range either
        if (orderedKind == Kind.NUMBER && bound.number() == null)
            throw InvalidExpressionException.at(path, "A range of partition keys needs a finite number");
        return bound;
    }

    /**
     * @return {@code null} when the literal is not a value of this type
     * @throws RuntimeException also when it is not
     */
    @Nullable
    private ByteBuffer convert(JsonValue literal)
    {
        switch (name)
        {
            case "ascii":
            case "text":
                return fromText(literal, Kind.STRING);
            case "tinyint":
            case "smallint":
            case "int":
            case "bigint":
                return literal.kind() == Kind.NUMBER ? fromInteger((NumberValue) literal) : null;
            case "float":
                return literal.kind() == Kind.NUMBER ? fromFloat(((NumberValue) literal).text()) : null;
            // the type refuses a fraction and an exponent
            case "varint":
            case "double":
            case "decimal":
                return literal.kind() == Kind.NUMBER ? type.fromString(((NumberValue) literal).text()) : null;
            case "boolean":
                return literal.kind() == Kind.BOOLEAN
                       ? type.fromString(Boolean.toString(((BooleanValue) literal).value())) : null;
            case "timestamp":
                return literal.kind() == Kind.DATE
                       ? ByteBuffer.allocate(Long.BYTES).putLong(0, ((DateValue) literal).millis()) : null;
            case "uuid":
            case "timeuuid":
                return fromText(literal, Kind.UUID);
            case "inet":
                String address = text(literal, Kind.INET);
                return address == null ? null : fromAddress(address);
            case "date":
                return fromText(literal, Kind.DAY);
            case "time":
                return fromText(literal, Kind.TIME);
            case "blob":
                return literal.kind() == Kind.STRING ? fromBlob(((TextValue) literal).text()) : null;
            default:
                return literal.kind() == Kind.STRING ? CqlConstants.parse(type, ((TextValue) literal).text()) : null;
        }
    }

    @Nullable
    private ByteBuffer fromText(JsonValue literal, Kind typed)
    {
        String text = text(literal, typed);
        return text == null ? null : type.fromString(text);
    }

    /**
     * @param typed the kind of the literals that have the type already
     */
    @Nullable
    private static String text(JsonValue literal, Kind typed)
    {
        if (literal.kind() == Kind.STRING)
            return ((TextValue) literal).text();
        return literal.kind() == typed ? ((TypedValue) literal).text() : null;
    }

    @Nullable
    private static ByteBuffer fromAddress(String text)
    {
        byte[] address = text.isEmpty() ? new byte[0] : Addresses.parse(text);
        return address == null ? null : ByteBuffer.wrap(address);
    }

    /**
     * The usual form does not need the parser of CQL.
     */
    private ByteBuffer fromBlob(String text)
    {
        if (text.startsWith("0x") && HEXADECIMAL.matchesAllOf(text.substring(2)))
            return type.fromString(text.substring(2));
        return CqlConstants.parse(type, text);
    }

    @Nullable
    private ByteBuffer fromFloat(String text)
    {
        boolean isOutOfRange = Float.isInfinite(Float.parseFloat(text)) && !text.endsWith("Infinity");
        return isOutOfRange ? null : type.fromString(text);
    }

    /**
     * The canonical value is rounded, so it can be an integer that the number is only near to.
     */
    @Nullable
    private ByteBuffer fromInteger(NumberValue literal)
    {
        if (!(literal.canonical() instanceof Long))
            return null;
        long integer = (Long) literal.canonical();
        String text = literal.text();
        // the exponent of a zero can be too large for a BigDecimal
        boolean isExact = integer == 0 ? isZero(text)
                                       : new BigDecimal(text).compareTo(BigDecimal.valueOf(integer)) == 0;
        return isExact ? type.fromString(Long.toString(integer)) : null;
    }

    private static boolean isZero(String text)
    {
        for (int i = 0; i < text.length(); i++)
        {
            char c = text.charAt(i);
            if (c == 'e' || c == 'E')
                return true;
            if (c >= '1' && c <= '9')
                return false;
        }
        return true;
    }
}
