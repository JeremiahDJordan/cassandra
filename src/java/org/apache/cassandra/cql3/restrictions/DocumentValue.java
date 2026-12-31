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

package org.apache.cassandra.cql3.restrictions;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

import org.apache.cassandra.cql3.AbstractMarker;
import org.apache.cassandra.cql3.ArrayLiteral;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.ColumnSpecification;
import org.apache.cassandra.cql3.Constants;
import org.apache.cassandra.cql3.Maps;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.Sets;
import org.apache.cassandra.cql3.Term;
import org.apache.cassandra.cql3.VariableSpecifications;
import org.apache.cassandra.cql3.functions.Function;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.AbstractTimeUUIDType;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.NumberType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.query.SearchWriter;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Pair;

/**
 * A value of CQL as the text that stands for it in a document.
 */
abstract class DocumentValue
{
    /** Each number with so many digits is the shortest one of its {@code double}. */
    private static final int DIGITS_OF_ANY_DOUBLE = 15;
    private static final int MAX_NUMBER_LENGTH = 1000;

    /** What a condition needs of its values. */
    static final class Context
    {
        final TableMetadata table;
        final VariableSpecifications boundNames;
        final List<Function> functions = new ArrayList<>();

        Context(TableMetadata table, VariableSpecifications boundNames)
        {
            this.table = table;
            this.boundNames = boundNames;
        }

        Term prepare(Term.Raw raw, String name, AbstractType<?> type)
        {
            Term term = raw.prepare(table.keyspace, new ColumnSpecification(table.keyspace, table.name, new ColumnIdentifier(name, true), type));
            term.collectMarkerSpecification(boundNames);
            term.addFunctionsTo(functions);
            return term;
        }
    }

    /**
     * @throws InvalidRequestException if the bound value has no place in a document
     */
    abstract String write(QueryOptions options);

    /**
     * @return the members of a list that is bound as a whole
     */
    List<String> writeElements(QueryOptions options)
    {
        throw new InvalidRequestException("Not a list");
    }

    /**
     * @param raw a literal, or anything whose type is written
     * @param name of the path, for messages
     */
    static DocumentValue of(Term.Raw raw, String name, Context context)
    {
        String literal = literal(raw, name);
        if (literal != null)
            return constant(literal);
        if (raw instanceof AbstractMarker.Raw)
            throw new InvalidRequestException(String.format("The type of the value for %1$s is unknown, as a document can have any. Write it before the marker, as in (text) ? or (double) ?", name));
        AbstractType<?> type = raw.getExactTypeIfKnown(context.table.keyspace);
        if (type == null)
            throw new InvalidRequestException(String.format("The type of the value %s for %s is unknown. Write it before the value, as in (text) %1$s", raw.getText(), name));
        return typed(raw, name, type, context);
    }

    /**
     * @param type that the operator takes
     */
    static DocumentValue ofType(Term.Raw raw, String name, AbstractType<?> type, Context context)
    {
        return typed(raw, name, type, context);
    }

    private static DocumentValue constant(String text)
    {
        return new DocumentValue()
        {
            @Override
            String write(QueryOptions options)
            {
                return text;
            }
        };
    }

    private static DocumentValue typed(Term.Raw raw, String name, AbstractType<?> type, Context context)
    {
        check(type, name);
        Term term = context.prepare(raw, name, type);
        return new DocumentValue()
        {
            private ByteBuffer bind(QueryOptions options)
            {
                ByteBuffer value = term.bindAndGet(options);
                if (value == null)
                    throw new InvalidRequestException(String.format("Invalid null value for %1$s. Use %1$s IS NULL, or = null for a null that is written in the document", name));
                if (value == ByteBufferUtil.UNSET_BYTE_BUFFER)
                    throw new InvalidRequestException("Invalid unset value for " + name);
                return value;
            }

            @Override
            String write(QueryOptions options)
            {
                return DocumentValue.write(type, bind(options), name);
            }

            @Override
            List<String> writeElements(QueryOptions options)
            {
                return elements(type, bind(options), name);
            }
        };
    }

    /**
     * @return the text of a literal as it is written, {@code null} for anything else
     */
    @Nullable
    private static String literal(Term.Raw raw, String name)
    {
        if (raw == Constants.NULL_LITERAL)
            return "null";
        if (raw instanceof Constants.Literal)
        {
            Constants.Literal literal = (Constants.Literal) raw;
            String text = literal.getRawText();
            switch (literal.type)
            {
                case STRING:
                    return SearchWriter.string(text);
                case INTEGER:
                case FLOAT:
                    return number(text, name);
                case BOOLEAN:
                    return Boolean.toString(Boolean.parseBoolean(text));
                case UUID:
                    return SearchWriter.object("$uuid", SearchWriter.string(text));
                default:
                    throw new InvalidRequestException(String.format("A document has no value like %s for %s", text, name));
            }
        }
        if (raw instanceof ArrayLiteral)
        {
            List<String> elements = new ArrayList<>();
            for (Term.Raw element : ((ArrayLiteral) raw).elements())
                elements.add(partOfLiteral(element, name));
            return SearchWriter.list(elements);
        }
        // {} is parsed as an empty set
        if (raw instanceof Sets.Literal)
        {
            if (!raw.getText().equals("{}"))
                throw new InvalidRequestException(String.format("A document has no sets like %s for %s. A list is written between square brackets", raw.getText(), name));
            return "{}";
        }
        if (raw instanceof Maps.Literal)
        {
            List<Pair<Term.Raw, Term.Raw>> entries = ((Maps.Literal) raw).entries;
            String[] members = new String[2 * entries.size()];
            for (int i = 0; i < entries.size(); i++)
            {
                Term.Raw key = entries.get(i).left;
                if (!(key instanceof Constants.Literal) || ((Constants.Literal) key).type != Constants.Type.STRING)
                    throw new InvalidRequestException(String.format("The member %s of the object for %s must be a name between quotes", key.getText(), name));
                members[2 * i] = member(((Constants.Literal) key).getRawText(), name);
                members[2 * i + 1] = partOfLiteral(entries.get(i).right, name);
            }
            return SearchWriter.object(members);
        }
        return null;
    }

    /**
     * An object with such a member can stand for a value of another type.
     */
    private static String member(String member, String name)
    {
        if (member.startsWith("$"))
            throw new InvalidRequestException(String.format("Invalid member %s in the object for %s, as its name begins with $. A date is written as (timestamp) '2025-05-01', and a UUID without quotes", member, name));
        return member;
    }

    private static String partOfLiteral(Term.Raw part, String name)
    {
        String literal = literal(part, name);
        if (literal == null)
            throw new InvalidRequestException(String.format("Invalid %s in the literal for %s. Only constants, lists and objects can be in it", part.getText(), name));
        return literal;
    }

    private static void check(AbstractType<?> columnType, String name)
    {
        AbstractType<?> type = columnType.unwrap();
        if (type instanceof ListType)
            check(((ListType<?>) type).getElementsType(), name);
        else if (type instanceof SetType)
            check(((SetType<?>) type).getElementsType(), name);
        else if (type instanceof MapType && isText(((MapType<?, ?>) type).getKeysType().unwrap()))
            check(((MapType<?, ?>) type).getValuesType(), name);
        else if (!isText(type) && !(type instanceof NumberType) && !(type instanceof BooleanType) && !(type instanceof TimestampType) && !isUuid(type))
            throw new InvalidRequestException(String.format("A document has no values of the type %s, so %s can't be compared with one", columnType.asCQL3Type(), name));
    }

    private static boolean isText(AbstractType<?> type)
    {
        return type instanceof UTF8Type || type instanceof AsciiType;
    }

    private static boolean isUuid(AbstractType<?> type)
    {
        return type instanceof UUIDType || type instanceof AbstractTimeUUIDType;
    }

    private static String write(AbstractType<?> columnType, ByteBuffer value, String name)
    {
        AbstractType<?> type = columnType.unwrap();
        if (value == null)
            return "null";
        if (type instanceof ListType || type instanceof SetType)
            return SearchWriter.list(elements(type, value, name));
        if (type instanceof MapType)
            return map((MapType<?, ?>) type, value, name);
        if (isText(type))
            return SearchWriter.string(type.getString(value));
        if (!value.hasRemaining())
            throw new InvalidRequestException(String.format("Invalid empty value of the type %s for %s", columnType.asCQL3Type(), name));
        Object composed = type.compose(value);
        if (type instanceof BooleanType)
            return composed.toString();
        if (type instanceof TimestampType)
            return SearchWriter.object("$date", Long.toString(((Date) composed).getTime()));
        if (isUuid(type))
            return SearchWriter.object("$uuid", SearchWriter.string(composed.toString()));
        // the shortest text of a float isn't the one of the double with its value
        if (type instanceof FloatType && !Float.isFinite((Float) composed) || type instanceof DoubleType && !Double.isFinite((Double) composed))
            throw new InvalidRequestException(String.format("A document has no value like %s for %s", composed, name));
        return number(composed.toString(), name);
    }

    private static List<String> elements(AbstractType<?> columnType, ByteBuffer value, String name)
    {
        AbstractType<?> type = columnType.unwrap();
        AbstractType<?> ofElements;
        Iterable<?> composed = (Iterable<?>) type.compose(value);
        if (type instanceof ListType)
            ofElements = ((ListType<?>) type).getElementsType();
        else
            ofElements = ((SetType<?>) type).getElementsType();
        List<String> elements = new ArrayList<>();
        for (Object element : composed)
            elements.add(write(ofElements, decompose(ofElements, element), name));
        return elements;
    }

    private static String map(MapType<?, ?> type, ByteBuffer value, String name)
    {
        Map<?, ?> composed = type.compose(value);
        String[] members = new String[2 * composed.size()];
        int i = 0;
        for (Map.Entry<?, ?> entry : composed.entrySet())
        {
            members[i++] = member((String) entry.getKey(), name);
            members[i++] = write(type.getValuesType(), decompose(type.getValuesType(), entry.getValue()), name);
        }
        return SearchWriter.object(members);
    }

    @SuppressWarnings("unchecked")
    @Nullable
    private static ByteBuffer decompose(AbstractType<?> type, @Nullable Object value)
    {
        return value == null ? null : ((AbstractType<Object>) type).decompose(value);
    }

    /**
     * The index has 64 bits of a whole number, and else a {@code double}. A number that is neither would be found as one near to it.
     */
    private static String number(String text, String name)
    {
        BigDecimal number;
        try
        {
            number = text.length() > MAX_NUMBER_LENGTH ? null : new BigDecimal(text);
        }
        catch (NumberFormatException e)
        {
            throw new InvalidRequestException(String.format("A document has no value like %s for %s", text, name));
        }
        if (number == null || !isExact(number))
            throw new InvalidRequestException(String.format("The number %s for %s has more digits than a document is searched for. Numbers can be of 64 bits, or have the digits of a double. Store longer ones as text",
                                                            text.length() > 50 ? text.substring(0, 50) + "..." : text, name));
        // CQL has forms that JSON doesn't have, such as 010 and 1.
        return number.toString();
    }

    private static boolean isExact(BigDecimal number)
    {
        if (number.signum() == 0)
            return true;
        // the scale can be far below, and the digits of the whole number too many to write
        if (number.precision() - (long) number.scale() <= 19 && number.stripTrailingZeros().scale() <= 0 && isLong(number))
            return true;
        double nearest = number.doubleValue();
        if (Double.isInfinite(nearest) || nearest == 0)
            return false;
        return number.stripTrailingZeros().precision() <= DIGITS_OF_ANY_DOUBLE && Math.abs(nearest) >= Double.MIN_NORMAL
               || number.compareTo(new BigDecimal(Double.toString(nearest))) == 0;
    }

    private static boolean isLong(BigDecimal number)
    {
        return number.setScale(0, RoundingMode.UNNECESSARY).toBigIntegerExact().bitLength() < Long.SIZE;
    }
}
