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
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;

import com.google.common.net.InetAddresses;

import com.esri.core.geometry.ogc.OGCPoint;

import org.apache.cassandra.cql3.FieldIdentifier;
import org.apache.cassandra.db.marshal.AbstractTimeUUIDType;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.marshal.ByteType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.CollectionType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.InetAddressType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.LexicalUUIDType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.PointType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.ShortType;
import org.apache.cassandra.db.marshal.SimpleDateType;
import org.apache.cassandra.db.marshal.TimeType;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.index.json.geo.PointArea;
import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.BooleanValue;
import org.apache.cassandra.index.json.model.JsonValue.ContainerValue;
import org.apache.cassandra.index.json.model.JsonValue.DateValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.model.JsonValue.TypedValue;
import org.apache.cassandra.serializers.CollectionSerializer;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.serializers.TimestampSerializer;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * The JSON values that stand for those of CQL, in documents and in the literals of a query.
 * <p>
 * The values of {@code uuid}, {@code date}, {@code time} and {@code inet} have the form of their type, and those of {@code blob} are strings in hexadecimal. The elements of a set have the order of their type, also in a literal that is compared
 * with all of the set. Numbers are those of documents: a whole one with more than 64 bits, or any other one with more digits than a {@code double}, is rounded.
 * Unlike them, a {@code float} or a {@code double} can be infinite or {@code NaN}, which are in the order of CQL. As in documents -0.0 is equal to 0.
 */
public final class ColumnValues
{
    private static final int MAX_NUMBER_LENGTH = DocumentLimits.INDEX.maxNumberLength;
    private static final double DIGITS_PER_BIT = 0.30102;
    private static final long NANOS_PER_DAY = TimeUnit.DAYS.toNanos(1);
    private static final Set<String> NOT_FINITE = Set.of("NaN", "Infinity", "-Infinity");

    private ColumnValues()
    {
    }

    /**
     * @return whether documents have the values of the type
     */
    public static boolean isSupported(AbstractType<?> columnType)
    {
        AbstractType<?> type = columnType.unwrap();
        if (type instanceof ListType)
            return isSupported(((ListType<?>) type).getElementsType());
        if (type instanceof SetType)
            return isSupported(((SetType<?>) type).getElementsType());
        if (type instanceof MapType)
            return isSupported(((MapType<?, ?>) type).getKeysType()) && isSupported(((MapType<?, ?>) type).getValuesType());
        if (type instanceof TupleType)
        {
            for (int i = 0; i < ((TupleType) type).size(); i++)
            {
                if (!isSupported(((TupleType) type).type(i)))
                    return false;
            }
            return true;
        }
        return isText(type) || isInteger(type) || typedKind(type) != null || type instanceof BytesType || type instanceof IntegerType || type instanceof DecimalType
               || type instanceof FloatType || type instanceof DoubleType || type instanceof BooleanType || type instanceof TimestampType || type instanceof PointType;
    }

    private static boolean isText(AbstractType<?> type)
    {
        return type instanceof UTF8Type || type instanceof AsciiType;
    }

    private static boolean isInteger(AbstractType<?> type)
    {
        return type instanceof Int32Type || type instanceof LongType || type instanceof ShortType || type instanceof ByteType;
    }

    private static boolean isUuid(AbstractType<?> type)
    {
        return type instanceof UUIDType || type instanceof AbstractTimeUUIDType || type instanceof LexicalUUIDType;
    }

    /**
     * @return {@code null} if the values don't have the form of the type
     */
    @Nullable
    private static Kind typedKind(AbstractType<?> type)
    {
        if (isUuid(type))
            return Kind.UUID;
        if (type instanceof InetAddressType)
            return Kind.INET;
        if (type instanceof SimpleDateType)
            return Kind.DAY;
        return type instanceof TimeType ? Kind.TIME : null;
    }

    /**
     * @param columnType a supported one
     * @param value its position is not changed
     * @return {@code null} for an empty value of a type that has none
     */
    @Nullable
    public static JsonValue of(AbstractType<?> columnType, ByteBuffer value)
    {
        AbstractType<?> type = columnType.unwrap();
        if (isText(type))
            return string(text(value));
        if (type instanceof BytesType)
            return string("0x" + ByteBufferUtil.bytesToHex(value));
        if (!value.hasRemaining())
            return null;
        if (type instanceof Int32Type)
            return integer(ByteBufferUtil.toInt(value));
        if (type instanceof LongType)
            return integer(ByteBufferUtil.toLong(value));
        if (type instanceof ShortType)
            return integer(ByteBufferUtil.toShort(value));
        if (type instanceof ByteType)
            return integer(value.get(value.position()));
        if (type instanceof TimestampType)
            return new DateValue(ByteBufferUtil.toLong(value));
        if (type instanceof BooleanType)
            return value.get(value.position()) == 0 ? BooleanValue.FALSE : BooleanValue.TRUE;
        if (type instanceof DoubleType)
            return number(ByteBufferUtil.toDouble(value));
        if (type instanceof FloatType)
            // its own text isn't the same in all versions of Java
            return number((double) ByteBufferUtil.toFloat(value));
        if (type instanceof IntegerType)
        {
            BigInteger number = IntegerType.instance.compose(value);
            return number(number, number);
        }
        if (type instanceof DecimalType)
        {
            // the type accepts a scale without digits
            if (value.remaining() <= Integer.BYTES)
                return new NumberValue("", null);
            BigDecimal number = DecimalType.instance.compose(value);
            return number(number.unscaledValue(), number);
        }
        // a tuple can have one that its type refuses
        if (type instanceof AbstractTimeUUIDType && (value.getLong(value.position()) >>> 12 & 0xF) != 1)
            return null;
        // the type accepts times that aren't in a day, which have no text
        if (type instanceof TimeType && (ByteBufferUtil.toLong(value) < 0 || ByteBufferUtil.toLong(value) >= NANOS_PER_DAY))
            return null;
        Kind kind = typedKind(type);
        if (kind != null)
            return new TypedValue(kind, type, value);
        if (type instanceof PointType)
        {
            OGCPoint point = PointType.instance.compose(value).getOgcPoint();
            Map<String, JsonValue> members = new LinkedHashMap<>();
            members.put(PointArea.LONGITUDE, number(point.X()));
            members.put(PointArea.LATITUDE, number(point.Y()));
            return ObjectValue.of(members);
        }
        return container(type, value);
    }

    /**
     * The type accepts some bytes that are no characters, which are replaced here.
     */
    private static String text(ByteBuffer utf8)
    {
        if (utf8.hasArray())
            return new String(utf8.array(), utf8.arrayOffset() + utf8.position(), utf8.remaining(), StandardCharsets.UTF_8);
        return new String(ByteBufferUtil.getArray(utf8), StandardCharsets.UTF_8);
    }

    private static JsonValue string(String text)
    {
        return new TextValue(Kind.STRING, text);
    }

    private static JsonValue integer(long number)
    {
        return new NumberValue(null, number);
    }

    private static JsonValue number(double number)
    {
        // its text can be that of another whole number with more than 53 bits
        return new NumberValue(Double.toString(number), Double.isFinite(number) ? Numbers.canonical(number) : number);
    }

    private static JsonValue number(String text)
    {
        return new NumberValue(text, Numbers.canonical(text, MAX_NUMBER_LENGTH));
    }

    /**
     * @param digits of the number, whose text isn't made if it would be too long
     */
    private static JsonValue number(BigInteger digits, Number number)
    {
        if ((digits.bitLength() - 1) * DIGITS_PER_BIT > MAX_NUMBER_LENGTH)
            return new NumberValue("", null);
        return number(number.toString());
    }

    private static JsonValue container(AbstractType<?> type, ByteBuffer value)
    {
        if (type instanceof ListType)
            return array(((ListType<?>) type).getElementsType(), value);
        if (type instanceof SetType)
            return array(((SetType<?>) type).getElementsType(), value);
        if (type instanceof MapType)
        {
            AbstractType<?> keys = ((MapType<?, ?>) type).getKeysType();
            AbstractType<?> values = ((MapType<?, ?>) type).getValuesType();
            Map<String, JsonValue> members = new LinkedHashMap<>();
            int position = CollectionSerializer.sizeOfCollectionSize();
            for (int i = CollectionSerializer.readCollectionSize(value, ByteBufferAccessor.instance); i > 0; i--)
            {
                ByteBuffer key = CollectionSerializer.readNonNullValue(value, ByteBufferAccessor.instance, position);
                position += CollectionSerializer.sizeOfValue(key, ByteBufferAccessor.instance);
                ByteBuffer ofKey = CollectionSerializer.readNonNullValue(value, ByteBufferAccessor.instance, position);
                position += CollectionSerializer.sizeOfValue(ofKey, ByteBufferAccessor.instance);
                add(members, name(keys, key), of(values, ofKey));
            }
            return ObjectValue.of(members);
        }
        if (!(type instanceof TupleType))
            throw new IllegalArgumentException("No JSON value for the type " + type);

        TupleType tuple = (TupleType) type;
        ByteBuffer[] fields = tuple.split(ByteBufferAccessor.instance, type instanceof UserType ? withoutUnknownFields((UserType) type, value) : value);
        if (type instanceof UserType)
        {
            Map<String, JsonValue> members = new LinkedHashMap<>();
            for (int i = 0; i < fields.length; i++)
                add(members, ((UserType) type).fieldNameAsString(i), fields[i] == null ? null : of(tuple.type(i), fields[i]));
            return ObjectValue.of(members);
        }
        List<JsonValue> elements = new ArrayList<>(fields.length);
        for (int i = 0; i < fields.length; i++)
        {
            JsonValue element = fields[i] == null ? null : of(tuple.type(i), fields[i]);
            add(elements, element);
        }
        return ArrayValue.of(elements);
    }

    /**
     * @return the value without the fields that were added to the type on another node and that this one doesn't know yet
     */
    private static ByteBuffer withoutUnknownFields(UserType type, ByteBuffer value)
    {
        int end = value.position();
        for (int i = 0; i < type.size(); i++)
        {
            if (value.limit() - end < Integer.BYTES)
                return value;
            end += Integer.BYTES + Math.max(0, value.getInt(end));
            if (end < 0 || end >= value.limit())
                return value;
        }
        ByteBuffer known = value.duplicate();
        known.limit(end);
        return known;
    }

    /**
     * @param columnType as this node knows it
     * @return whether the value has fields that aren't in its document as this node doesn't know them yet
     */
    public static boolean hasUnknownFields(AbstractType<?> columnType, ByteBuffer value)
    {
        AbstractType<?> type = columnType.unwrap();
        if (!value.hasRemaining())
            return false;
        if (type instanceof TupleType)
        {
            ByteBuffer known = type instanceof UserType ? withoutUnknownFields((UserType) type, value) : value;
            if (known.remaining() < value.remaining())
                return true;
            ByteBuffer[] fields = ((TupleType) type).split(ByteBufferAccessor.instance, known);
            for (int i = 0; i < fields.length; i++)
            {
                if (fields[i] != null && hasUnknownFields(((TupleType) type).type(i), fields[i]))
                    return true;
            }
            return false;
        }
        if (!(type instanceof CollectionType))
            return false;
        List<AbstractType<?>> types = type instanceof MapType ? List.of(((MapType<?, ?>) type).getKeysType(), ((MapType<?, ?>) type).getValuesType())
                                                              : List.of(type instanceof SetType ? ((SetType<?>) type).getElementsType() : ((ListType<?>) type).getElementsType());
        int position = CollectionSerializer.sizeOfCollectionSize();
        for (int i = CollectionSerializer.readCollectionSize(value, ByteBufferAccessor.instance); i > 0; i--)
        {
            for (AbstractType<?> ofElement : types)
            {
                ByteBuffer element = CollectionSerializer.readNonNullValue(value, ByteBufferAccessor.instance, position);
                position += CollectionSerializer.sizeOfValue(element, ByteBufferAccessor.instance);
                if (hasUnknownFields(ofElement, element))
                    return true;
            }
        }
        return false;
    }

    /**
     * @param type of the column as this node knows it
     * @return as for a frozen value
     */
    public static boolean hasUnknownFields(AbstractType<?> type, ComplexColumnData cells)
    {
        for (Cell<?> cell : cells)
        {
            if (cell.isTombstone())
                continue;
            ByteBuffer path = cell.path().get(0);
            if (type instanceof UserType)
            {
                int field = ByteBufferUtil.toShort(path);
                if (field >= ((UserType) type).size() || hasUnknownFields(((UserType) type).type(field), cell.buffer()))
                    return true;
            }
            else if (type instanceof SetType)
            {
                if (hasUnknownFields(((SetType<?>) type).getElementsType(), path))
                    return true;
            }
            else if (type instanceof MapType && hasUnknownFields(((MapType<?, ?>) type).getKeysType(), path)
                     || hasUnknownFields(type instanceof MapType ? ((MapType<?, ?>) type).getValuesType() : ((ListType<?>) type).getElementsType(), cell.buffer()))
                return true;
        }
        return false;
    }

    private static JsonValue array(AbstractType<?> type, ByteBuffer collection)
    {
        int size = CollectionSerializer.readCollectionSize(collection, ByteBufferAccessor.instance);
        int position = CollectionSerializer.sizeOfCollectionSize();
        List<JsonValue> elements = new ArrayList<>(size);
        for (int i = 0; i < size; i++)
        {
            ByteBuffer element = CollectionSerializer.readNonNullValue(collection, ByteBufferAccessor.instance, position);
            position += CollectionSerializer.sizeOfValue(element, ByteBufferAccessor.instance);
            add(elements, of(type, element));
        }
        return ArrayValue.of(elements);
    }

    private static void add(List<JsonValue> elements, @Nullable JsonValue element)
    {
        // an empty value has its place, too
        elements.add(element == null ? JsonValue.NullValue.INSTANCE : element);
    }

    private static void add(Map<String, JsonValue> members, @Nullable String name, @Nullable JsonValue value)
    {
        if (name != null && value != null)
            members.put(name, value);
    }

    /**
     * @return the name of the member of a map, {@code null} for a key that the type accepts and that has no text
     */
    @Nullable
    public static String name(AbstractType<?> keyType, ByteBuffer key)
    {
        AbstractType<?> type = keyType.unwrap();
        if (isText(type))
            return text(key);
        if (type instanceof DecimalType && key.remaining() <= Integer.BYTES || type instanceof TimeType && of(type, key) == null)
            return null;
        if (!type.isCollection() && !(type instanceof TupleType))
            return type.getString(key);
        try
        {
            return type.getString(key);
        }
        catch (RuntimeException | AssertionError e)
        {
            // one of its elements has no text
            return null;
        }
    }

    /**
     * @param map a frozen one
     */
    public static List<ByteBuffer> keys(ByteBuffer map)
    {
        int size = CollectionSerializer.readCollectionSize(map, ByteBufferAccessor.instance);
        int position = CollectionSerializer.sizeOfCollectionSize();
        List<ByteBuffer> keys = new ArrayList<>(size);
        for (int i = 0; i < size; i++)
        {
            ByteBuffer key = CollectionSerializer.readNonNullValue(map, ByteBufferAccessor.instance, position);
            position += CollectionSerializer.sizeOfValue(key, ByteBufferAccessor.instance);
            position = CollectionSerializer.skipValue(map, ByteBufferAccessor.instance, position);
            keys.add(key);
        }
        return keys;
    }

    /**
     * @param type of the column
     * @param nowInSec the cells that aren't live then are left out
     * @return the collection or the type that has the cells, {@code null} if it is empty
     */
    @Nullable
    public static JsonValue of(AbstractType<?> type, ComplexColumnData cells, long nowInSec)
    {
        if (type instanceof MapType || type instanceof UserType)
        {
            Map<String, JsonValue> members = new LinkedHashMap<>();
            for (Cell<?> cell : cells)
            {
                if (!cell.isLive(nowInSec))
                    continue;
                ByteBuffer path = cell.path().get(0);
                if (type instanceof MapType)
                {
                    add(members, name(((MapType<?, ?>) type).getKeysType(), path), of(((MapType<?, ?>) type).getValuesType(), cell.buffer()));
                    continue;
                }
                int field = ByteBufferUtil.toShort(path);
                if (field >= ((UserType) type).size())
                    continue;
                add(members, ((UserType) type).fieldNameAsString(field), of(((UserType) type).type(field), cell.buffer()));
            }
            return members.isEmpty() ? null : ObjectValue.of(members);
        }
        List<JsonValue> elements = new ArrayList<>(cells.cellsCount());
        for (Cell<?> cell : cells)
        {
            if (cell.isLive(nowInSec))
                add(elements, type instanceof SetType ? of(((SetType<?>) type).getElementsType(), cell.path().get(0)) : of(((ListType<?>) type).getElementsType(), cell.buffer()));
        }
        return elements.isEmpty() ? null : ArrayValue.of(elements);
    }

    /**
     * @param columnType of the column at the start of the path
     * @param segments the path
     * @param isElement whether the literal is compared with the elements of an array only
     * @return the literal as documents have an equal value: a number or a text for a {@code timestamp}, the texts {@code NaN}, {@code Infinity} and {@code -Infinity} for
     * a {@code float} or a {@code double}, and the texts of a {@code uuid}, {@code date}, {@code time}, {@code inet} or {@code blob}. Any other literal as it is
     * @throws MarshalException if a text isn't one of the type
     */
    public static JsonValue literal(AbstractType<?> columnType, List<String> segments, JsonValue literal, boolean isElement)
    {
        AbstractType<?> type = typeAt(columnType, segments);
        if (type == null)
            return literal;
        if (isElement && (type instanceof ListType || type instanceof SetType))
            return literal(memberType(type, "0"), literal);
        return isElement && hasArrays(type) ? literalOfAnyField((TupleType) type, literal) : literal(type, literal);
    }

    /**
     * @param columnType of the column at the start of the path
     * @param segments the path, which can end in a wildcard for all members
     * @return whether a value there or an element of it can be a string
     */
    public static boolean canHaveText(AbstractType<?> columnType, List<String> segments)
    {
        return canHaveText(columnType, segments, false);
    }

    /**
     * @param columnType of the column at the start of the path
     * @param segments the path, which can end in a wildcard for all members
     * @param throughArrays whether non-positional steps go through arrays of objects
     * @return whether a value there or an element of it can be a string
     */
    public static boolean canHaveText(AbstractType<?> columnType, List<String> segments, boolean throughArrays)
    {
        if (throughArrays)
            return canHaveText(columnType.unwrap(), segments, 1);
        if (!segments.get(segments.size() - 1).equals("*") || segments.size() == 1)
            return typeAt(columnType, segments) != null && typeWithoutText(columnType, segments) == null;
        AbstractType<?> type = typeAt(columnType, segments.subList(0, segments.size() - 1));
        if (!(type instanceof UserType))
            return type instanceof MapType && typeWithoutText(((MapType<?, ?>) type).getValuesType(), segments.subList(0, 1)) == null;
        for (AbstractType<?> field : ((UserType) type).fieldTypes())
        {
            if (typeWithoutText(field, segments.subList(0, 1)) == null)
                return true;
        }
        return false;
    }

    private static boolean canHaveText(AbstractType<?> type, List<String> segments, int from)
    {
        if (from == segments.size())
            return typeWithoutText(type, segments.subList(0, 1)) == null;
        if (from == segments.size() - 1 && segments.get(from).equals("*") && segments.size() > 1)
            return canHaveTextInMembers(type, segments);
        String name = segments.get(from);
        AbstractType<?> member = memberType(type, name);
        if (member != null)
            return canHaveText(member, segments, from + 1);
        if (EscapedPaths.arrayPosition(name) >= 0)
            return false;
        return canHaveTextInElements(type, segments, from);
    }

    private static boolean canHaveTextInMembers(AbstractType<?> type, List<String> segments)
    {
        if (type instanceof UserType)
        {
            for (AbstractType<?> field : ((UserType) type).fieldTypes())
            {
                if (typeWithoutText(field, segments.subList(0, 1)) == null)
                    return true;
            }
            return false;
        }
        if (type instanceof MapType)
            return typeWithoutText(((MapType<?, ?>) type).getValuesType(), segments.subList(0, 1)) == null;
        return canHaveTextInElements(type, segments, segments.size() - 1);
    }

    private static boolean canHaveTextInElements(AbstractType<?> type, List<String> segments, int from)
    {
        if (type instanceof ListType)
            return canHaveTextInObject(((ListType<?>) type).getElementsType().unwrap(), segments, from);
        if (type instanceof SetType)
            return canHaveTextInObject(((SetType<?>) type).getElementsType().unwrap(), segments, from);
        if (type instanceof TupleType && !(type instanceof UserType))
        {
            TupleType tuple = (TupleType) type;
            for (int i = 0; i < tuple.size(); i++)
            {
                if (canHaveTextInObject(tuple.type(i).unwrap(), segments, from))
                    return true;
            }
        }
        return false;
    }

    private static boolean canHaveTextInObject(AbstractType<?> element, List<String> segments, int from)
    {
        if (!(element instanceof UserType) && !(element instanceof MapType))
            return false;
        if (from == segments.size() - 1 && segments.get(from).equals("*"))
            return canHaveTextInMembers(element, segments);
        AbstractType<?> member = memberType(element, segments.get(from));
        return member != null && canHaveText(member, segments, from + 1);
    }

    /**
     * @param columnType of the column at the start of the path
     * @param segments the path
     * @return the type of the values there or of the elements of a list or a set there, {@code null} if one of them can be a string, or if the column has no type there
     */
    @Nullable
    public static AbstractType<?> typeWithoutText(AbstractType<?> columnType, List<String> segments)
    {
        AbstractType<?> type = typeAt(columnType, segments);
        if (type instanceof ListType || type instanceof SetType)
            type = memberType(type, "0");
        else if (hasArrays(type))
        {
            for (int i = 0; i < ((TupleType) type).size(); i++)
            {
                if (canHave(((TupleType) type).type(i).unwrap(), Kind.STRING))
                    return null;
            }
        }
        return type == null || canHave(type, Kind.STRING) ? null : type;
    }

    private static JsonValue literal(AbstractType<?> columnType, JsonValue literal)
    {
        AbstractType<?> type = columnType.unwrap();
        if (type instanceof ListType || type instanceof SetType || type instanceof MapType || type instanceof TupleType)
            return literalOfContainer(type, literal);
        if (type instanceof TimestampType && literal.kind() == Kind.NUMBER && ((NumberValue) literal).canonical() instanceof Long)
            return new DateValue((Long) ((NumberValue) literal).canonical());
        if (type instanceof FloatType && literal.kind() == Kind.NUMBER && ((NumberValue) literal).canonical() != null)
        {
            float rounded = Float.parseFloat(((NumberValue) literal).text());
            return Float.isInfinite(rounded) ? literal : number((double) rounded);
        }
        boolean isUuid = literal.kind() == Kind.UUID && isUuid(type);
        if (type instanceof DoubleType && literal.kind() == Kind.NUMBER && ((NumberValue) literal).canonical() != null)
            return number(Double.parseDouble(((NumberValue) literal).text()));
        Kind typed = typedKind(type);
        if (typed != null && literal.kind() != typed && (literal.kind() == Kind.NUMBER || literal.kind() == Kind.BOOLEAN || literal.kind() == Kind.UUID))
            throw notOf(type, textOf(literal));
        if (literal.kind() != Kind.STRING && !isUuid)
            return literal;
        String text = isUuid ? ((TypedValue) literal).text() : ((TextValue) literal).text();
        try
        {
            if (type instanceof TimestampType)
                return new DateValue(millis(text));
            if ((type instanceof FloatType || type instanceof DoubleType) && NOT_FINITE.contains(text))
                return number(Double.parseDouble(text));
            if (isUuid(type) && DocumentParser.isUuid(text))
                return of(type, type.fromString(text));
            // without a look-up of a name
            if (type instanceof InetAddressType)
                return of(type, InetAddressType.instance.decompose(InetAddresses.forString(text)));
            if (type instanceof BytesType && text.regionMatches(true, 0, "0x", 0, 2) && DocumentParser.isHexadecimal(text, 2, text.length() - 2))
                return of(type, type.fromString(text.substring(2)));
            if (type instanceof SimpleDateType || type instanceof TimeType)
                return of(type, type.fromString(text));
        }
        catch (MarshalException | IllegalArgumentException e)
        {
            throw notOf(type, text);
        }
        if (isUuid(type) || type instanceof BytesType)
            throw notOf(type, text);
        return literal;
    }

    /**
     * Each node reads the query, so a text may not mean something else on another one. One without a time zone is in UTC, unlike in CQL, and "now" isn't accepted.
     */
    private static long millis(String text)
    {
        try
        {
            return TimestampSerializer.dateStringToTimestamp(text + 'Z');
        }
        catch (MarshalException e)
        {
            // has a time zone, or is a number
        }
        if (text.equalsIgnoreCase("now"))
            throw notOf(TimestampType.instance, text);
        return TimestampSerializer.dateStringToTimestamp(text);
    }

    private static String textOf(JsonValue literal)
    {
        if (literal.kind() == Kind.BOOLEAN)
            return Boolean.toString(((BooleanValue) literal).value());
        return literal.kind() == Kind.NUMBER ? ((NumberValue) literal).text() : ((TypedValue) literal).text();
    }

    private static MarshalException notOf(AbstractType<?> type, String text)
    {
        return new MarshalException("Not a value of the type " + type.asCQL3Type() + ": " + text);
    }

    private static JsonValue literalOfContainer(AbstractType<?> type, JsonValue literal)
    {
        // a condition on an array is also one on its elements
        if (type instanceof ListType || type instanceof SetType)
        {
            AbstractType<?> elements = memberType(type, "0");
            return literal.kind() != Kind.ARRAY || hasArrays(elements) && !hasArray(literal) ? literal(elements, literal) : literalOfElements(type, literal);
        }
        if (type instanceof TupleType && !(type instanceof UserType))
            return literal.kind() == Kind.ARRAY ? literalOfElements(type, literal) : literalOfAnyField((TupleType) type, literal);
        if (literal.kind() != Kind.OBJECT)
            return literal;
        Map<String, JsonValue> members = new LinkedHashMap<>();
        for (int i : inOrderOfType(type, (ObjectValue) literal))
        {
            String name = ((ObjectValue) literal).name(i);
            AbstractType<?> member = memberType(type, name);
            JsonValue value = ((ObjectValue) literal).value(i);
            members.put(name, member == null ? value : literal(member, value));
        }
        return ObjectValue.of(members);
    }

    private static JsonValue literalOfElements(AbstractType<?> type, JsonValue array)
    {
        List<JsonValue> elements = new ArrayList<>(array.size());
        for (int i = 0; i < array.size(); i++)
        {
            AbstractType<?> member = memberType(type, Integer.toString(i));
            JsonValue element = ((ArrayValue) array).element(i);
            elements.add(member == null ? element : literal(member, element));
        }
        // those that are containers have to be written in the order of the type
        if (type instanceof SetType && !memberType(type, "0").isCollection() && !(memberType(type, "0") instanceof TupleType))
            elements.sort((left, right) -> Arrays.compareUnsigned(Encodings.sortKey(left, Integer.MAX_VALUE), Encodings.sortKey(right, Integer.MAX_VALUE)));
        return ArrayValue.of(elements);
    }

    /**
     * Values of CQL have no order of their members, but the documents made of them have that of the type.
     *
     * @return the positions of the members, last those that the type can't have
     */
    private static List<Integer> inOrderOfType(AbstractType<?> type, ObjectValue literal)
    {
        List<Integer> positions = new ArrayList<>(literal.size());
        List<ByteBuffer> keys = new ArrayList<>(literal.size());
        for (int i = 0; i < literal.size(); i++)
        {
            positions.add(i);
            keys.add(type instanceof MapType ? key(((MapType<?, ?>) type).getKeysType(), literal.name(i)) : null);
        }
        if (type instanceof MapType)
            positions.sort(Comparator.comparing(keys::get, Comparator.nullsLast(((MapType<?, ?>) type).getKeysType())));
        else if (type instanceof UserType)
            positions.sort(Comparator.comparingInt(i -> positionOfField((UserType) type, literal.name(i))));
        return positions;
    }

    private static int positionOfField(UserType type, String name)
    {
        int position = type.fieldNames().indexOf(FieldIdentifier.forInternalString(name));
        return position < 0 ? Integer.MAX_VALUE : position;
    }

    /**
     * @return the key with the name, {@code null} if the type has none
     */
    @Nullable
    private static ByteBuffer key(AbstractType<?> keyType, String name)
    {
        try
        {
            return keyType.fromString(name);
        }
        catch (RuntimeException e)
        {
            return null;
        }
    }

    /**
     * @throws MarshalException also if the literal stands for different values in two of the fields
     */
    private static JsonValue literalOfAnyField(TupleType type, JsonValue literal)
    {
        JsonValue found = null;
        MarshalException refused = null;
        for (int i = 0; i < type.size(); i++)
        {
            JsonValue ofField;
            try
            {
                ofField = literal(type.type(i), literal);
            }
            catch (MarshalException e)
            {
                refused = e;
                continue;
            }
            if (!canHave(type.type(i).unwrap(), ofField.kind()))
                continue;
            if (found != null && !isSame(found, ofField))
                throw new MarshalException("The value isn't the same in all fields of the type " + type.asCQL3Type() + ". Name the position of one of them in the path");
            found = ofField;
        }
        if (found == null && refused != null)
            throw refused;
        return found == null ? literal : found;
    }

    private static boolean isSame(JsonValue left, JsonValue right)
    {
        if (left.kind() != right.kind())
            return false;
        return left.isContainer() ? Arrays.equals(TypedValueEncoder.containerHash((ContainerValue) left), TypedValueEncoder.containerHash((ContainerValue) right))
                                  : Arrays.equals(Encodings.sortKey(left, Integer.MAX_VALUE), Encodings.sortKey(right, Integer.MAX_VALUE));
    }

    private static boolean canHave(AbstractType<?> type, Kind kind)
    {
        switch (kind)
        {
            case STRING:
                return isText(type) || type instanceof BytesType;
            case UUID:
            case INET:
            case DAY:
            case TIME:
                return typedKind(type) == kind;
            case DATE:
                return type instanceof TimestampType;
            case BOOLEAN:
                return type instanceof BooleanType;
            case NUMBER:
                return isInteger(type) || type instanceof IntegerType || type instanceof DecimalType || type instanceof FloatType || type instanceof DoubleType;
            case ARRAY:
                return hasArrays(type);
            case OBJECT:
                return type instanceof MapType || type instanceof UserType || type instanceof PointType;
            default:
                return false;
        }
    }

    private static boolean hasArrays(AbstractType<?> type)
    {
        return type instanceof ListType || type instanceof SetType || type instanceof TupleType && !(type instanceof UserType);
    }

    private static boolean hasArray(JsonValue array)
    {
        for (int i = 0; i < array.size(); i++)
        {
            if (((ArrayValue) array).element(i).kind() == Kind.ARRAY)
                return true;
        }
        return false;
    }

    /**
     * @param columnType of the column at the start of the path
     * @param segments the path
     * @return the path in which each segment of digits is only a member or only a position, as the type at this place has the one or the other
     */
    public static List<String> membersAndPositions(AbstractType<?> columnType, List<String> segments)
    {
        List<String> steps = new ArrayList<>(segments);
        AbstractType<?> type = columnType.unwrap();
        for (int i = 1; i < steps.size() && type != null; i++)
        {
            String segment = steps.get(i);
            if (EscapedPaths.isEither(segment) && (type.isCollection() || type instanceof TupleType))
                steps.set(i, type instanceof MapType || type instanceof UserType ? EscapedPaths.member(segment) : EscapedPaths.position(EscapedPaths.arrayPosition(segment)));
            type = memberType(type, segment);
        }
        return steps;
    }

    /**
     * @return whether a value at the path is an array, which goes for all values of a type
     */
    public static boolean isArray(AbstractType<?> columnType, List<String> segments)
    {
        AbstractType<?> type = typeAt(columnType, segments);
        return type instanceof ListType || type instanceof SetType || type instanceof TupleType && !(type instanceof UserType);
    }

    /**
     * @return {@code null} if the column can't have a value there
     */
    @Nullable
    private static AbstractType<?> typeAt(AbstractType<?> columnType, List<String> segments)
    {
        AbstractType<?> type = columnType.unwrap();
        for (int i = 1; i < segments.size() && type != null; i++)
        {
            boolean isInAnyField = type instanceof TupleType && !(type instanceof UserType) && i + 1 < segments.size() && (segments.get(i).equals(EscapedPaths.ANY) || segments.get(i).equals(EscapedPaths.EACH));
            type = isInAnyField ? memberOfAnyField((TupleType) type, segments.get(++i)) : memberType(type, segments.get(i));
        }
        return type;
    }

    /**
     * @return the type of the members with this name in the fields of a tuple, or a tuple of their types if these differ. {@code null} if there is none, or if one of several types
     * is that of a container
     */
    @Nullable
    private static AbstractType<?> memberOfAnyField(TupleType tuple, String name)
    {
        List<AbstractType<?>> types = new ArrayList<>();
        boolean hasContainer = false;
        for (int i = 0; i < tuple.size(); i++)
        {
            AbstractType<?> field = tuple.type(i).unwrap();
            AbstractType<?> member = field instanceof UserType || field instanceof MapType ? memberType(field, name) : null;
            if (member == null || types.contains(member))
                continue;
            types.add(member);
            hasContainer |= member.isCollection() || member instanceof TupleType;
        }
        if (types.size() == 1)
            return types.get(0);
        return types.isEmpty() || hasContainer ? null : new TupleType(types);
    }

    @Nullable
    private static AbstractType<?> memberType(AbstractType<?> type, String name)
    {
        if (name.equals(EscapedPaths.EACH) && !(type instanceof ListType) && !(type instanceof SetType))
            return type;
        AbstractType<?> member = null;
        int position = EscapedPaths.arrayPosition(name);
        String memberName = EscapedPaths.memberName(name);
        boolean isElement = position >= 0 || name.equals(EscapedPaths.ANY) || name.equals(EscapedPaths.EACH);
        if (type instanceof MapType)
            member = memberName == null ? null : ((MapType<?, ?>) type).getValuesType();
        else if (type instanceof ListType)
            member = isElement ? ((ListType<?>) type).getElementsType() : null;
        else if (type instanceof SetType)
            member = isElement ? ((SetType<?>) type).getElementsType() : null;
        else if (type instanceof TupleType)
        {
            int field = !(type instanceof UserType) ? position : memberName == null ? -1 : ((UserType) type).fieldNames().indexOf(FieldIdentifier.forInternalString(memberName));
            member = field < 0 || field >= ((TupleType) type).size() ? null : ((TupleType) type).type(field);
        }
        return member == null ? null : member.unwrap();
    }
}
