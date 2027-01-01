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

import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.index.json.model.ColumnValues;
import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.InvalidJsonException;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.BooleanValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.model.ParsedDocument;
import org.apache.cassandra.index.json.model.SpecialNames;
import org.apache.cassandra.index.json.model.ValuePath;
import org.apache.cassandra.index.json.pattern.StringPattern;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.serializers.MarshalException;

/**
 * The parser of the expression of a query. Every part is checked, also one that does not change the result. In the same
 * pass every {@code $not} is pushed down to the operators and the constants are simplified away.
 * <p>
 * Time and memory are proportional to the text, which has at most {@link #MAX_STATEMENT_BYTES}. Filter group parsing
 * uses recursion bounded by {@link FilterLimits#maxDepth}, while literal value checking is iterative because JSON
 * literals can nest up to {@link DocumentParser#MAX_NESTING} levels.
 */
public final class QueryExpressionParser
{
    private static final int MAX_STATEMENT_BYTES = 65_501;

    private static final String AND = "$and";
    private static final String OR = "$or";
    private static final String NOT = "$not";
    /** The negation of {@link #OR}. */
    private static final String NOR = "$nor";
    private static final String LIKE = "$like";
    /** Not an operator, but an option of {@link #LIKE}. */
    private static final String ESCAPE = "$escape";
    private static final String REGEXP = "$regexp";
    /** The one of other databases, which also finds a part of a string. */
    private static final String REGEX = "$regex";

    private static final Map<String, Operator> OPERATORS = Map.ofEntries(Map.entry("$eq", Operator.EQ),
                                                                         Map.entry("$ne", Operator.NE),
                                                                         Map.entry("$gt", Operator.GT),
                                                                         Map.entry("$gte", Operator.GTE),
                                                                         Map.entry("$lt", Operator.LT),
                                                                         Map.entry("$lte", Operator.LTE),
                                                                         Map.entry("$in", Operator.IN),
                                                                         Map.entry("$nin", Operator.NOT_IN),
                                                                         Map.entry("$all", Operator.ALL),
                                                                         Map.entry("$exists", Operator.EXISTS),
                                                                         Map.entry("$null", Operator.NULL),
                                                                         Map.entry("$hasValue", Operator.HAS_VALUE),
                                                                         Map.entry("$size", Operator.SIZE),
                                                                         Map.entry("$elemMatch", Operator.ELEM_MATCH),
                                                                         Map.entry(LIKE, Operator.LIKE),
                                                                         Map.entry("$fuzzy", Operator.FUZZY),
                                                                         Map.entry(REGEXP, Operator.REGEXP),
                                                                         Map.entry("$geoWithin", Operator.GEO_WITHIN));

    private static final String VECTOR = "$vector";
    private static final String CANDIDATES = "candidates";
    static final String TRACK_TOTAL_HITS = "track_total_hits";

    /** Reserved keys that this release does not support. */
    private static final Map<String, String> UNSUPPORTED_KEYS = Map.of("degraded", "degraded reads",
                                                                       "after", "cursors of sorted queries",
                                                                       "skip", "skip in sorted queries",
                                                                       "route", "routing of sorted queries",
                                                                       "aggs", "aggregations",
                                                                       "verify", "verified aggregations",
                                                                       "consistency", "a consistency level");

    private final int maxNumberLength;
    private final TextOperands texts;
    private final FilterLimits limits;
    /** Of the rows that are the documents, {@code null} for documents with any members. */
    @Nullable
    private final Map<String, AbstractType<?>> columns;
    /** Of the only column of the partition key, if it is one of the {@link #columns}. */
    @Nullable
    private final IdType keyType;
    @Nullable
    private final String keyColumn;
    private int properties;
    private int objects;
    @Nullable
    private ValuePath idPath;
    private final List<Filter.Condition> idConditions = new ArrayList<>();
    private final List<ValuePath> idConditionPaths = new ArrayList<>();
    /** Of the filter for an element that is being parsed, {@code null} outside of one. */
    @Nullable
    private Elements elements;

    private QueryExpressionParser(int maxNumberLength, TextPaths textPaths, FilterLimits limits, @Nullable Map<String, AbstractType<?>> columns, @Nullable String keyColumn,
                                  @Nullable IdType keyType)
    {
        this.columns = columns;
        this.keyColumn = keyColumn;
        this.keyType = keyType;
        this.maxNumberLength = maxNumberLength;
        this.texts = new TextOperands(textPaths);
        this.limits = limits;
    }

    /**
     * Parses the expression of a statement.
     *
     * @param text as the client wrote it; its position is not changed
     * @param maxNumberLength the characters above which a number is unrepresentable
     * @param textPaths the paths where the expression can search for words
     */
    public static QueryExpression parseStatement(ByteBuffer text,
                                                 int maxNumberLength,
                                                 TextPaths textPaths) throws InvalidExpressionException
    {
        return parseStatement(text, maxNumberLength, textPaths, FilterLimits.DEFAULT);
    }

    /**
     * Parses the expression of a statement on documents that are rows.
     *
     * @param columns the types of the columns that the documents have, by their names
     * @param keyColumn the only column of the partition key, {@code null} if there are several
     * @param keyType its type
     */
    public static QueryExpression parseStatement(ByteBuffer text,
                                                 int maxNumberLength,
                                                 TextPaths textPaths,
                                                 Map<String, AbstractType<?>> columns,
                                                 @Nullable String keyColumn,
                                                 @Nullable IdType keyType) throws InvalidExpressionException
    {
        return new QueryExpressionParser(maxNumberLength, textPaths, FilterLimits.DEFAULT, columns, keyColumn, keyType).parse(text);
    }

    static QueryExpression parseStatement(ByteBuffer text,
                                          int maxNumberLength,
                                          TextPaths textPaths,
                                          FilterLimits limits) throws InvalidExpressionException
    {
        return new QueryExpressionParser(maxNumberLength, textPaths, limits, null, null, null).parse(text);
    }

    private static void check(ByteBuffer text) throws InvalidExpressionException
    {
        if (text.remaining() > MAX_STATEMENT_BYTES)
            throw new InvalidExpressionException("The expression has " + text.remaining() + " bytes, more than " +
                                                 MAX_STATEMENT_BYTES);
        if (isEncoded(text))
            throw new InvalidExpressionException("The expression starts with the identity of an index, which only a " +
                                                 "node can add: it must be a JSON object");
    }

    private static boolean isEncoded(ByteBuffer value)
    {
        int position = value.position();
        while (position < value.limit() && value.get(position) >= '0' && value.get(position) <= '9')
            position++;
        return position > value.position() && position < value.limit() && value.get(position) == ':';
    }

    static ObjectValue read(ByteBuffer text, int maxNumberLength) throws InvalidExpressionException
    {
        check(text);
        ParsedDocument document;
        try
        {
            document = DocumentParser.parseExpression(text, maxNumberLength);
        }
        catch (InvalidJsonException e)
        {
            throw new InvalidExpressionException(e.getMessage());
        }
        if (document.duplicateMember() != null)
            throw InvalidExpressionException.at(document.duplicateMember(), "Duplicate member name");
        if (document.loneSurrogate() != null)
            throw InvalidExpressionException.at(document.loneSurrogate(), "String with a lone surrogate");

        return document.root();
    }

    private QueryExpression parse(ByteBuffer text) throws InvalidExpressionException
    {
        ObjectValue root = read(text, maxNumberLength);
        Filter filter = Filter.EVERY_DOCUMENT;
        ObjectValue rawFilter = null;
        SortOrder sort = null;
        int candidates = 0;
        boolean tracksTotal = false;
        for (int i = 0; i < root.size(); i++)
        {
            String key = root.name(i);
            JsonValue value = root.value(i);
            ValuePath path = ValuePath.ROOT.member(key);
            switch (key)
            {
                case "filter":
                    filter = parseFilter(value, path);
                    rawFilter = (ObjectValue) value;
                    break;
                case "sort":
                    sort = parseSort(value, path);
                    break;
                case CANDIDATES:
                    candidates = parseCandidates(value, path);
                    break;
                case TRACK_TOTAL_HITS:
                    tracksTotal = booleanValue(value, path);
                    break;
                default:
                    if (UNSUPPORTED_KEYS.containsKey(key))
                        throw unsupported(UNSUPPORTED_KEYS.get(key), path);
                    throw InvalidExpressionException.at(path, "Unknown key");
            }
        }
        if (candidates > 0)
        {
            if (sort == null || sort.vector() == null)
                throw InvalidExpressionException.at(ValuePath.ROOT.member(CANDIDATES), "Only a sort by " + VECTOR + " has candidates");
            sort = new SortOrder(sort.vector(), candidates);
        }
        Filter left = RepeatedConditions.leaveOut(filter, sort == null ? null : sort.search());
        return new QueryExpression(left, rawFilter, sort, idPath, idConditions, idConditionPaths, maxNumberLength, tracksTotal, left != filter);
    }

    /**
     * @return {@code null} when the value asks for no order
     */
    @Nullable
    private SortOrder parseSort(JsonValue value, ValuePath position) throws InvalidExpressionException
    {
        if (value.kind() != Kind.OBJECT)
            throw InvalidExpressionException.at(position, "Not an object with a path");
        ObjectValue paths = (ObjectValue) value;
        if (paths.size() == 0)
            return null;
        if (paths.size() > SortOrder.MAX_FIELDS)
            throw InvalidExpressionException.at(position, "More than " + SortOrder.MAX_FIELDS + " sort fields");

        List<SortOrder.Field> fields = new ArrayList<>(paths.size());
        for (int i = 0; i < paths.size(); i++)
        {
            String path = paths.name(i);
            ValuePath pathPosition = position.member(path);
            JsonValue direction = paths.value(i);
            if (path.equals(VECTOR) || path.equals(TextOperands.SEARCH) || direction.kind() == Kind.STRING)
            {
                if (paths.size() > 1)
                    throw InvalidExpressionException.at(position, "A sort by " + (path.equals(VECTOR) ? VECTOR : "text score") + " cannot have other fields");
                if (path.equals(VECTOR))
                    return new SortOrder(parseVector(direction, pathPosition), 0);
                if (path.equals(TextOperands.SEARCH))
                    return texts.search(direction, pathPosition);
                return texts.shortSearch(path, direction, pathPosition);
            }
            fields.add(sortField(path, direction, pathPosition));
        }
        return new SortOrder(fields);
    }

    private SortOrder.Field sortField(String path, JsonValue direction, ValuePath pathPosition) throws InvalidExpressionException
    {
        boolean descending = false;
        SortOrder.Missing missing = null;
        if (direction.kind() == Kind.OBJECT)
        {
            ObjectValue options = (ObjectValue) direction;
            for (int i = 0; i < options.size(); i++)
            {
                String name = options.name(i);
                JsonValue option = options.value(i);
                String text = option.kind() == Kind.STRING ? ((TextValue) option).text() : null;
                if (name.equals("order"))
                {
                    if (!"asc".equals(text) && !"desc".equals(text))
                        throw InvalidExpressionException.at(pathPosition.member(name), "Expected 'asc' or 'desc'");
                    descending = "desc".equals(text);
                }
                else if (name.equals("missing"))
                {
                    if (!"_first".equals(text) && !"_last".equals(text))
                        throw InvalidExpressionException.at(pathPosition.member(name), "Expected '_first' or '_last'");
                    missing = "_first".equals(text) ? SortOrder.Missing.FIRST : SortOrder.Missing.LAST;
                }
                else
                    throw InvalidExpressionException.at(pathPosition.member(name), "Unknown sort option");
            }
        }
        else
        {
            Number number = direction.kind() == Kind.NUMBER ? ((NumberValue) direction).canonical() : null;
            if (!(number instanceof Long) || Math.abs((Long) number) != 1)
                throw InvalidExpressionException.at(pathPosition, "Neither 1 nor -1");
            descending = (Long) number < 0;
        }
        if (path.startsWith("$key."))
        {
            if (columns != null)
                throw InvalidExpressionException.at(pathPosition, "For an index of rows, name the column itself without $key.");
            List<String> parts = segments(path, pathPosition);
            if (parts.size() != 2 || parts.get(1).isEmpty())
                throw InvalidExpressionException.at(pathPosition, "Expected one column name after $key.");
            if (missing != null)
                throw InvalidExpressionException.at(pathPosition.member("missing"), "A key column always has a value");
            return new SortOrder.Field(path, descending, parts.get(1), null);
        }
        Field field = parseField(path, pathPosition);
        if (field.isId)
            throw unsupported("a sort on " + SpecialNames.ID, pathPosition);
        if (field.hasOnlyExistence)
            throw InvalidExpressionException.at(pathPosition, "No sort is possible on this path");
        return new SortOrder.Field(EscapedPaths.join(ofOneValue(field.segments, pathPosition)), descending, null, missing);
    }

    /**
     * @return the segments for a sort, in which one of digits is the first position in an array. The index has no order of the values at another one
     */
    private static List<String> ofOneValue(List<String> segments, ValuePath position) throws InvalidExpressionException
    {
        List<String> steps = new ArrayList<>(segments.size());
        for (String segment : segments)
        {
            if (segment.equals(EscapedPaths.EACH))
                throw InvalidExpressionException.at(position, "A sort goes through no array");
            int place = EscapedPaths.arrayPosition(segment);
            if (!steps.isEmpty() && place > 0)
                throw InvalidExpressionException.at(position, "A sort by an element of an array is only possible for the first one, at position 0" +
                                                              (EscapedPaths.isEither(segment) ? ". The member of an object with the name " + segment + " is written &=" + segment : ""));
            steps.add(!steps.isEmpty() && place == 0 ? EscapedPaths.position(0) : segment);
        }
        return steps;
    }

    /**
     * @param value an array of numbers, or {@code {"$binary": ..}} with the base64 of floats whose highest byte comes first
     */
    private static float[] parseVector(JsonValue value, ValuePath position) throws InvalidExpressionException
    {
        if (value.kind() == Kind.BINARY)
        {
            ByteBuffer bytes = ByteBuffer.wrap(Base64.getDecoder().decode(((TextValue) value).text()));
            if (bytes.remaining() == 0 || bytes.remaining() % Float.BYTES != 0)
                throw InvalidExpressionException.at(position, "Not a vector: " + bytes.remaining() + " bytes, and each number has " + Float.BYTES);
            float[] vector = new float[bytes.remaining() / Float.BYTES];
            bytes.asFloatBuffer().get(vector);
            return vector;
        }

        if (value.kind() != Kind.ARRAY || ((ArrayValue) value).size() == 0)
            throw InvalidExpressionException.at(position, "Neither an array of numbers nor an object with $binary");
        ArrayValue numbers = (ArrayValue) value;
        float[] vector = new float[numbers.size()];
        for (int i = 0; i < vector.length; i++)
        {
            Number number = numbers.element(i).kind() == Kind.NUMBER ? ((NumberValue) numbers.element(i)).canonical() : null;
            if (number == null)
                throw InvalidExpressionException.at(position.element(i), "Not a number");
            vector[i] = number.floatValue();
        }
        return vector;
    }

    private static int parseCandidates(JsonValue value, ValuePath position) throws InvalidExpressionException
    {
        Number number = value.kind() == Kind.NUMBER ? ((NumberValue) value).canonical() : null;
        if (!(number instanceof Long) || (Long) number < 1 || (Long) number > SortOrder.MAX_CANDIDATES)
            throw InvalidExpressionException.at(position, "Not an integer from 1 to " + SortOrder.MAX_CANDIDATES);
        return number.intValue();
    }

    static InvalidExpressionException unsupported(String feature, ValuePath path)
    {
        return InvalidExpressionException.at(path, "This release does not support " + feature);
    }

    private static boolean booleanValue(JsonValue value, ValuePath path) throws InvalidExpressionException
    {
        if (value.kind() != Kind.BOOLEAN)
            throw InvalidExpressionException.at(path, "Not a boolean");
        return ((BooleanValue) value).value();
    }

    private static long integerValue(JsonValue value, ValuePath path) throws InvalidExpressionException
    {
        Number number = value.kind() == Kind.NUMBER ? ((NumberValue) value).canonical() : null;
        if (!(number instanceof Long) || (Long) number < 0)
            throw InvalidExpressionException.at(path, "Not an integer of 0 or more");
        return (Long) number;
    }

    private Filter parseFilter(JsonValue filter, ValuePath path) throws InvalidExpressionException
    {
        return parseFilterObject(filter, path, 0, false);
    }

    /**
     * All the members of a filter object must hold, so one of them is enough when it is negated.
     */
    private Filter parseFilterObject(JsonValue filter, ValuePath path, int depth, boolean isNegated)
    throws InvalidExpressionException
    {
        if (filter.kind() != Kind.OBJECT)
            throw InvalidExpressionException.at(path, "Not an object with conditions");
        objects++;
        if (objects > limits.maxObjects)
            throw InvalidExpressionException.at(path, "More than " + limits.maxObjects + " filter objects");

        ObjectValue object = (ObjectValue) filter;
        GroupAccumulator group = new GroupAccumulator(!isNegated);
        for (int i = 0; i < object.size(); i++)
        {
            String name = object.name(i);
            JsonValue value = object.value(i);
            ValuePath memberPath = path.member(name);
            switch (name)
            {
                case AND:
                case OR:
                    checkDepth(depth, memberPath);
                    if (value.kind() != Kind.ARRAY)
                        throw InvalidExpressionException.at(memberPath, "Not an array of filters");
                    group.add(parseLogicalArray((ArrayValue) value, memberPath, depth + 1, isNegated,
                                                name.equals(AND) != isNegated));
                    break;
                case NOR:
                    checkDepth(depth, memberPath);
                    if (value.kind() != Kind.ARRAY)
                        throw InvalidExpressionException.at(memberPath, "Not an array of filters");
                    group.add(parseLogicalArray((ArrayValue) value, memberPath, depth + 1, !isNegated, !isNegated));
                    break;
                case NOT:
                    checkDepth(depth, memberPath);
                    group.add(parseFilterObject(value, memberPath, depth + 1, !isNegated));
                    break;
                default:
                    parseConditions(group, name, value, memberPath, isNegated, depth);
            }
        }
        return group.result();
    }

    private Filter parseLogicalArray(ArrayValue array, ValuePath path, int depth, boolean isNegated, boolean isConjunction)
    throws InvalidExpressionException
    {
        GroupAccumulator group = new GroupAccumulator(isConjunction);
        for (int i = 0; i < array.size(); i++)
            group.add(parseFilterObject(array.element(i), path.element(i), depth, isNegated));
        return group.result();
    }

    private void checkDepth(int depth, ValuePath path) throws InvalidExpressionException
    {
        if (depth == limits.maxDepth)
            throw InvalidExpressionException.at(path, "More than " + limits.maxDepth + " nested $and, $or, $nor and $not");
    }

    /**
     * @param name the path of the field, or an unknown operator
     * @param position of the operand in the expression
     */
    private void parseConditions(GroupAccumulator group, String name, JsonValue operand, ValuePath position, boolean isNegated, int depth)
    throws InvalidExpressionException
    {
        if (!hasOperators(operand))
        {
            Field field = parseField(name, position);
            group.add(parseOperator(field, Operator.EQ, operand, position, isNegated, null, depth));
            return;
        }

        ObjectValue operators = (ObjectValue) operand;
        if (operators.get(REGEX) != null)
            throw InvalidExpressionException.at(position.member(REGEX), "Unknown operator, use " + REGEXP + ", which matches the whole string (.*text.* for a part)");
        for (int i = 0; i < operators.size(); i++)
        {
            String operator = operators.name(i);
            // before the name is read as one path, which it is not for this operator
            if (operator.equals(TextOperands.MATCH) || operator.equals(TextOperands.PHRASE))
            {
                if (operators.size() > 1)
                    throw InvalidExpressionException.at(position, operator + " must be the only operator");
                if (elements != null)
                    checkIsInElement(name, position.member(operator));
                // at one of the paths, or negated at none
                GroupAccumulator paths = new GroupAccumulator(isNegated);
                ValuePath at = position.member(operator);
                List<Filter> filters = operator.equals(TextOperands.MATCH) ? texts.match(name, operators.value(i), at, isNegated)
                                                                           : texts.phrase(name, operators.value(i), at, isNegated);
                for (Filter filter : filters)
                {
                    countProperty(position);
                    paths.add(filter);
                }
                group.add(paths.result());
                return;
            }
            if (operator.equals(ESCAPE) && operators.get(LIKE) != null)
                continue;
            if (!OPERATORS.containsKey(operator))
                throw InvalidExpressionException.at(position.member(operator), "Unknown operator");
        }

        Field field = parseField(name, position);
        for (int i = 0; i < operators.size(); i++)
        {
            String operator = operators.name(i);
            if (operator.equals(ESCAPE))
                continue;
            group.add(parseOperator(field, OPERATORS.get(operator), operators.value(i), position.member(operator),
                                    isNegated, operators.get(ESCAPE), depth));
        }
    }

    /**
     * The paths of words begin at the document also in the filter for an element.
     */
    private void checkIsInElement(String paths, ValuePath position) throws InvalidExpressionException
    {
        List<String> names = segments(EscapedPaths.withoutPositions(EscapedPaths.join(elements.array)), position);
        for (String path : paths.split(",", -1))
        {
            List<String> segments = segments(path.trim(), position);
            if (segments.size() < names.size() || !segments.subList(0, names.size()).equals(names))
                throw InvalidExpressionException.at(position, "The path of the words isn't in the element");
            elements.isOfElements |= segments.size() == names.size();
            elements.isOfMembers |= segments.size() > names.size();
        }
    }

    /**
     * An object with a name that starts with $ has only operators, unless it is written for an extended value: a valid
     * one is not an object.
     */
    private static boolean hasOperators(JsonValue operand)
    {
        if (operand.kind() != Kind.OBJECT)
            return false;
        ObjectValue object = (ObjectValue) operand;
        if (object.size() == 1 && SpecialNames.isExtendedValue(object.name(0)))
            return false;
        for (int i = 0; i < object.size(); i++)
        {
            if (object.name(i).startsWith("$"))
                return true;
        }
        return false;
    }

    private static List<String> segments(String name, ValuePath position) throws InvalidExpressionException
    {
        try
        {
            return EscapedPaths.split(name);
        }
        catch (IllegalArgumentException e)
        {
            throw InvalidExpressionException.at(position, "An ampersand must be followed by a dot, an ampersand, a position in an array or = and the digits of a name");
        }
    }

    private Field parseField(String name, ValuePath position) throws InvalidExpressionException
    {
        if (elements != null)
            return parseFieldOfElement(name, position);
        if (name.isEmpty())
            throw InvalidExpressionException.at(position, "Empty path");
        List<String> segments = new ArrayList<>(segments(name, position));
        // a document is an object, so its first step is a member with or without a mark
        String first = EscapedPaths.memberName(segments.get(0));
        if (first == null)
            throw InvalidExpressionException.at(position, "A document has no positions");
        segments.set(0, first);
        if (columns != null)
        {
            if (!columns.containsKey(first))
                throw InvalidExpressionException.at(position, "The index has no column " + first);
            segments = ColumnValues.membersAndPositions(columns.get(first), segments);
        }
        boolean isId = first.equals(SpecialNames.ID);
        boolean isReserved = SpecialNames.isReservedField(first);
        checkSegments(segments, isReserved ? 1 : 0, position);
        if (segments.size() > 1 && (isId || isReserved))
            throw InvalidExpressionException.at(position, "Path below " + first);
        if (isId && idPath == null)
            idPath = position;
        return new Field(EscapedPaths.join(segments), segments, segments, isId, isReserved);
    }

    private static void checkSegments(List<String> segments, int from, ValuePath position) throws InvalidExpressionException
    {
        for (int i = from; i < segments.size(); i++)
        {
            if (segments.get(i).startsWith("$"))
                throw InvalidExpressionException.at(position, "Unknown operator, or path segment that starts with $");
            if (segments.get(i).equals(EscapedPaths.ANY))
                throw InvalidExpressionException.at(position, "Any position of an array can't be in a path");
        }
    }

    /**
     * @param name a path from the element on, empty for the element itself
     */
    private Field parseFieldOfElement(String name, ValuePath position) throws InvalidExpressionException
    {
        List<String> fromRoot = new ArrayList<>(elements.array);
        if (!fromRoot.get(fromRoot.size() - 1).equals(EscapedPaths.EACH))
            fromRoot.add(EscapedPaths.ANY);
        int start = fromRoot.size();
        fromRoot.addAll(segments(name, position));
        checkSegments(fromRoot, start, position);
        if (columns != null)
            fromRoot = ColumnValues.membersAndPositions(columns.get(fromRoot.get(0)), fromRoot);
        List<String> segments = fromRoot.subList(start, fromRoot.size());
        if (segments.isEmpty())
            elements.isOfElements = true;
        else if (EscapedPaths.memberName(segments.get(0)) == null)
            elements.isOfPositions = true;
        else
            elements.isOfMembers = true;
        return new Field(EscapedPaths.join(segments), segments, fromRoot, false, false);
    }

    /**
     * @param operator one that has a boolean as its operand
     */
    private Filter parsePresence(Field field, Operator operator, JsonValue value, ValuePath position, boolean isNegated)
    throws InvalidExpressionException
    {
        boolean isTrue = booleanValue(value, position) != isNegated;
        if (field.isId)
            return isTrue == (operator != Operator.NULL) ? Filter.EVERY_DOCUMENT : Filter.NOTHING;
        return new Filter.Condition(field.path, field.segments, isTrue ? operator : operator.negation(), Collections.emptyList());
    }

    /**
     * @param escape the operand of {@link #ESCAPE} beside the operator, or {@code null} when there is none
     */
    private Filter parseOperator(Field field, Operator operator, JsonValue value, ValuePath position, boolean isNegated, @Nullable JsonValue escape, int depth)
    throws InvalidExpressionException
    {
        countProperty(position);
        if (operator == Operator.EXISTS)
            return parsePresence(field, operator, value, position, isNegated);
        if (field.hasOnlyExistence)
            throw InvalidExpressionException.at(position, "Only $exists is accepted on this path");
        if (operator == Operator.NULL || operator == Operator.HAS_VALUE)
            return parsePresence(field, operator, value, position, isNegated);
        if (field.isId && (operator.isPattern() || operator == Operator.GEO_WITHIN || operator == Operator.ELEM_MATCH || operator == Operator.SIZE))
            throw InvalidExpressionException.at(position, "The operator is not accepted on " + SpecialNames.ID);

        List<JsonValue> literals;
        switch (operator)
        {
            case IN:
            case NOT_IN:
            case ALL:
                literals = parseList(field, value, position);
                break;
            case SIZE:
                if (value.kind() == Kind.OBJECT)
                    return rangeCondition(field, isNegated ? Operator.NOT_SIZE : Operator.SIZE, (ObjectValue) value, position);
                integerValue(value, position);
                literals = Collections.singletonList(value);
                break;
            case ELEM_MATCH:
                if (isFilter(value))
                    return elementFilter(field, value, position, isNegated, depth);
                return elementCondition(field, isNegated ? Operator.NOT_ELEM_MATCH : Operator.ELEM_MATCH, value, position);
            case LIKE:
                return patternCondition(field, isNegated ? Operator.NOT_LIKE : Operator.LIKE, value, PatternOperands.like(value, position, escape), position);
            case FUZZY:
                return patternCondition(field, isNegated ? Operator.NOT_FUZZY : Operator.FUZZY, value, PatternOperands.fuzzy(value, position), position);
            case REGEXP:
                return patternCondition(field, isNegated ? Operator.NOT_REGEXP : Operator.REGEXP, value, PatternOperands.regexp(value, position), position);
            case GEO_WITHIN:
                checkLiteral(field, value, position);
                return new Filter.Condition(field.path, field.segments, isNegated ? Operator.NOT_GEO_WITHIN : operator, Collections.singletonList(value), null, GeoOperands.within(value, position));
            default:
                checkLiteral(field, value, position);
                if (operator.isRange() && !isOrdered(value))
                    throw InvalidExpressionException.at(position, "Not a value with an order");
                literals = Collections.singletonList(value);
        }
        if (operator == Operator.ALL && literals.isEmpty())
            throw InvalidExpressionException.at(position, "Empty list");
        if (field.isId && operator == Operator.ALL)
            throw InvalidExpressionException.at(position, "The operator is not accepted on " + SpecialNames.ID);

        Operator result = isNegated ? operator.negation() : operator;
        if (literals.isEmpty())
            return result == Operator.IN ? Filter.NOTHING : Filter.EVERY_DOCUMENT;
        if (operator != Operator.SIZE)
            literals = inDocuments(field, literals, operator == Operator.ALL, position);
        boolean isOnKey = field.isId || namesKeys(field, result, literals, position);
        if (isOnKey && idPath == null)
            idPath = position;
        Filter.Condition condition = isOnKey ? new Filter.Condition(SpecialNames.ID, Collections.singletonList(SpecialNames.ID), result, literals)
                                             : new Filter.Condition(field.path, field.segments, result, literals);
        if (isOnKey)
        {
            idConditions.add(condition);
            idConditionPaths.add(position);
        }
        return condition;
    }

    /**
     * @return whether the operand of {@code $elemMatch} is a filter for the element, and not a value or a range for it
     */
    private static boolean isFilter(JsonValue operand)
    {
        if (operand.kind() != Kind.OBJECT)
            return false;
        ObjectValue members = (ObjectValue) operand;
        for (int i = 0; i < members.size(); i++)
        {
            String name = members.name(i);
            if (!name.startsWith("$") || name.equals(AND) || name.equals(OR) || name.equals(NOT) || name.equals(NOR))
                return true;
        }
        return false;
    }

    private Filter elementFilter(Field field, JsonValue operand, ValuePath position, boolean isNegated, int depth) throws InvalidExpressionException
    {
        checkDepth(depth, position);
        Elements outer = elements;
        Elements current = new Elements(field.fromRoot);
        elements = current;
        Filter filter = parseFilterObject(operand, position, depth + 1, false);
        elements = outer;
        if ((current.isOfMembers ? 1 : 0) + (current.isOfPositions ? 1 : 0) + (current.isOfElements ? 1 : 0) > 1)
            throw InvalidExpressionException.at(position, "Conditions on members, on positions and on the element itself can't be in the filter for one element");
        if (filter.kind() == Filter.Kind.NOTHING)
            return isNegated ? Filter.EVERY_DOCUMENT : Filter.NOTHING;
        Filter ofValue = current.isOfElements ? conditionOnElement(field, filter, isNegated ? Operator.NOT_ELEM_MATCH : Operator.ELEM_MATCH) : null;
        if (ofValue != null)
            return ofValue;
        Kind asked = current.isOfMembers || EscapedPaths.EACH.equals(field.segments.isEmpty() ? null : field.segments.get(field.segments.size() - 1)) ? Kind.OBJECT : current.isOfPositions ? Kind.ARRAY : null;
        return new Filter.ElementMatch(field.path, field.segments, asked, filter, isNegated);
    }

    /**
     * @param filter for the element itself
     * @return the same as a condition on the array, {@code null} if it isn't a value or a range for the element
     */
    @Nullable
    private static Filter conditionOnElement(Field field, Filter filter, Operator operator)
    {
        List<Filter> members = filter.kind() == Filter.Kind.AND ? ((Filter.Group) filter).members() : Collections.singletonList(filter);
        List<Operator> ranges = new ArrayList<>(2);
        List<JsonValue> bounds = new ArrayList<>(2);
        for (Filter member : members)
        {
            if (member.kind() != Filter.Kind.CONDITION)
                return null;
            Filter.Condition condition = (Filter.Condition) member;
            if (members.size() == 1 && (condition.operator() == Operator.EQ || condition.operator() == Operator.IN))
                return new Filter.Condition(field.path, field.segments, operator, condition.literals());
            if (!condition.operator().isRange())
                return null;
            ranges.add(condition.operator());
            bounds.add(condition.literals().get(0));
        }
        if (ranges.size() > 2 || ranges.size() == 2 && (ranges.get(0).isLowerBound() == ranges.get(1).isLowerBound() || bounds.get(0).kind() != bounds.get(1).kind()))
            return null;
        return new Filter.Condition(field.path, field.segments, operator, bounds, ranges);
    }

    /**
     * An element is equal to a value, which one outside of an array isn't.
     */
    private Filter elementCondition(Field field, Operator operator, JsonValue operand, ValuePath position) throws InvalidExpressionException
    {
        if (operand.kind() != Kind.OBJECT || ((ObjectValue) operand).size() == 0)
            throw InvalidExpressionException.at(position, "Not an object with a condition");
        ObjectValue members = (ObjectValue) operand;
        Operator equality = OPERATORS.get(members.name(0));
        if (members.size() > 1 || equality != Operator.EQ && equality != Operator.IN)
            return rangeCondition(field, operator, members, position);

        JsonValue wanted = members.value(0);
        ValuePath member = position.member(members.name(0));
        List<JsonValue> literals;
        if (equality == Operator.IN)
            literals = parseList(field, wanted, member);
        else
        {
            checkLiteral(field, wanted, member);
            literals = Collections.singletonList(wanted);
        }
        if (literals.isEmpty())
            return operator == Operator.ELEM_MATCH ? Filter.NOTHING : Filter.EVERY_DOCUMENT;
        return new Filter.Condition(field.path, field.segments, operator, inDocuments(field, literals, true, member));
    }

    /**
     * One element, or the length of the array, is in all of the ranges, unlike with conditions of their own.
     */
    private Filter rangeCondition(Field field, Operator operator, ObjectValue members, ValuePath position) throws InvalidExpressionException
    {
        boolean isOfLength = operator == Operator.SIZE || operator == Operator.NOT_SIZE;
        if (members.size() == 0)
            throw InvalidExpressionException.at(position, "Not an object with a condition");
        List<Operator> ranges = new ArrayList<>(2);
        List<JsonValue> bounds = new ArrayList<>(2);
        for (int i = 0; i < members.size(); i++)
        {
            ValuePath member = position.member(members.name(i));
            Operator range = OPERATORS.get(members.name(i));
            if (range == null || !range.isRange())
                throw unsupported(isOfLength ? "other conditions on a length than a number or $gt, $gte, $lt and $lte"
                                             : "other conditions on an element than one $eq or $in or a range of $gt, $gte, $lt and $lte", member);
            JsonValue bound = members.value(i);
            if (isOfLength)
                integerValue(bound, member);
            else
            {
                checkLiteral(field, bound, member);
                bound = inDocuments(field, bound, true, member);
                if (!isOrdered(bound))
                    throw InvalidExpressionException.at(member, "Not a value with an order");
            }
            for (int other = 0; other < bounds.size(); other++)
            {
                if (ranges.get(other).isLowerBound() == range.isLowerBound())
                    throw InvalidExpressionException.at(member, "A second bound on the same side");
                if (bounds.get(other).kind() != bound.kind())
                    throw InvalidExpressionException.at(member, "The bounds have different types");
            }
            ranges.add(range);
            bounds.add(bound);
        }
        return new Filter.Condition(field.path, field.segments, operator, bounds, ranges);
    }

    /**
     * @return whether the condition is one on the column of the partition key that names keys, as one on {@code _id} does
     */
    private boolean namesKeys(Field field, Operator operator, List<JsonValue> literals, ValuePath position)
    {
        if (elements != null || operator != Operator.EQ && operator != Operator.IN || field.segments.size() > 1 || !field.segments.get(0).equals(keyColumn) || !keyType.hasOneKeyForEachValue())
            return false;
        try
        {
            for (JsonValue literal : literals)
                keyType.key(literal, position);
            return true;
        }
        catch (InvalidExpressionException e)
        {
            // the document decides, as for any other column
            return false;
        }
    }

    /**
     * @param areElements whether they are compared with the elements of an array only
     * @return the literals as documents have equal values
     */
    private List<JsonValue> inDocuments(Field field, List<JsonValue> literals, boolean areElements, ValuePath position) throws InvalidExpressionException
    {
        if (columns == null)
            return literals;
        List<JsonValue> converted = new ArrayList<>(literals.size());
        for (JsonValue literal : literals)
            converted.add(inDocuments(field, literal, areElements, position));
        return converted;
    }

    private JsonValue inDocuments(Field field, JsonValue literal, boolean isElement, ValuePath position) throws InvalidExpressionException
    {
        try
        {
            if (columns == null)
                return literal;
            // an element itself has the types that the elements of its array can have
            boolean isOfElement = field.segments.isEmpty() && !isElement;
            List<String> segments = isOfElement ? field.fromRoot.subList(0, field.fromRoot.size() - 1) : field.fromRoot;
            return ColumnValues.literal(columns.get(field.fromRoot.get(0)), segments, literal, isElement || isOfElement);
        }
        catch (MarshalException e)
        {
            throw InvalidExpressionException.at(position, e.getMessage());
        }
    }

    private Filter patternCondition(Field field, Operator operator, JsonValue operand, StringPattern pattern, ValuePath position) throws InvalidExpressionException
    {
        AbstractType<?> type = columns == null ? null : ColumnValues.typeWithoutText(columns.get(field.fromRoot.get(0)), field.fromRoot);
        if (type != null)
            throw InvalidExpressionException.at(position, "The operator needs a text, not a value of the type " + type.asCQL3Type() + ". Use an equality or a range");
        return new Filter.Condition(field.path, field.segments, operator, Collections.singletonList(operand), pattern, null);
    }

    private void countProperty(ValuePath position) throws InvalidExpressionException
    {
        properties++;
        if (properties > limits.maxProperties)
            throw InvalidExpressionException.at(position, "More than " + limits.maxProperties + " operators");
    }

    private List<JsonValue> parseList(Field field, JsonValue list, ValuePath position) throws InvalidExpressionException
    {
        if (list.kind() != Kind.ARRAY)
            throw InvalidExpressionException.at(position, "Not an array of values");
        if (list.size() > limits.maxInValues)
            throw InvalidExpressionException.at(position, "List of " + list.size() + " values, more than " +
                                                          limits.maxInValues);
        List<JsonValue> literals = new ArrayList<>(list.size());
        for (int i = 0; i < list.size(); i++)
        {
            JsonValue literal = ((ArrayValue) list).element(i);
            checkLiteral(field, literal, position.element(i));
            literals.add(literal);
        }
        return literals;
    }

    private static boolean isOrdered(JsonValue value)
    {
        return value.kind() != Kind.NULL && !value.isContainer();
    }

    private void checkLiteral(Field field, JsonValue literal, ValuePath position) throws InvalidExpressionException
    {
        if (field.isId && literal.kind() == Kind.NULL)
            throw InvalidExpressionException.at(position, "null is not accepted on " + SpecialNames.ID);
        checkScalar(literal, position);
        if (!literal.isContainer())
            return;

        Deque<JsonValue> containers = new ArrayDeque<>();
        Deque<ValuePath> positions = new ArrayDeque<>();
        containers.add(literal);
        positions.add(position);
        while (!containers.isEmpty())
        {
            JsonValue container = containers.poll();
            ValuePath containerPosition = positions.poll();
            boolean isArray = container.kind() == Kind.ARRAY;
            for (int i = 0; i < container.size(); i++)
            {
                JsonValue value;
                ValuePath valuePosition;
                if (isArray)
                {
                    value = ((ArrayValue) container).element(i);
                    valuePosition = containerPosition.element(i);
                }
                else
                {
                    ObjectValue object = (ObjectValue) container;
                    value = object.value(i);
                    valuePosition = containerPosition.member(object.name(i));
                    checkName(object, object.name(i), valuePosition);
                }
                checkScalar(value, valuePosition);
                if (value.isContainer())
                {
                    containers.add(value);
                    positions.add(valuePosition);
                }
            }
        }
    }

    private static void checkName(ObjectValue object, String name, ValuePath position)
    throws InvalidExpressionException
    {
        if (!name.startsWith("$"))
            return;
        if (object.size() == 1 && SpecialNames.isExtendedValue(name))
            throw InvalidExpressionException.at(position, "Invalid value");
        throw InvalidExpressionException.at(position, "Member name that starts with $ in a value");
    }

    private void checkScalar(JsonValue value, ValuePath position) throws InvalidExpressionException
    {
        if (value.kind() == Kind.BINARY)
            throw InvalidExpressionException.at(position, "$binary is not accepted in a filter");
        if (value.kind() == Kind.NUMBER && ((NumberValue) value).canonical() == null)
            throw InvalidExpressionException.at(position, "Number out of range, or with more than " +
                                                          maxNumberLength + " characters");
    }

    private static final class Field
    {
        private final String path;
        private final List<String> segments;
        /** The same if the path isn't in the filter for an element. */
        private final List<String> fromRoot;
        private final boolean isId;
        private final boolean hasOnlyExistence;

        private Field(String path, List<String> segments, List<String> fromRoot, boolean isId, boolean hasOnlyExistence)
        {
            this.path = path;
            this.segments = segments;
            this.fromRoot = fromRoot;
            this.isId = isId;
            this.hasOnlyExistence = hasOnlyExistence;
        }
    }

    /**
     * What the filter for an element is about.
     */
    private static final class Elements
    {
        /** The segments of the path of the array, from the document on. */
        private final List<String> array;
        private boolean isOfMembers;
        private boolean isOfPositions;
        private boolean isOfElements;

        private Elements(List<String> array)
        {
            this.array = array;
        }
    }

    /**
     * Collects the members of a conjunction or disjunction while folding constants.
     */
    private static final class GroupAccumulator
    {
        private final boolean isConjunction;
        private final List<Filter> members = new ArrayList<>();
        /** A constant member gives the result, whatever the others are. */
        private boolean isDecided;

        private GroupAccumulator(boolean isConjunction)
        {
            this.isConjunction = isConjunction;
        }

        private void add(Filter member)
        {
            Filter.Kind kind = member.kind();
            if (kind == (isConjunction ? Filter.Kind.NOTHING : Filter.Kind.EVERY_DOCUMENT))
                isDecided = true;
            else if (kind != Filter.Kind.NOTHING && kind != Filter.Kind.EVERY_DOCUMENT)
                members.add(member);
        }

        private Filter result()
        {
            if (isDecided)
                return isConjunction ? Filter.NOTHING : Filter.EVERY_DOCUMENT;
            if (members.isEmpty())
                return isConjunction ? Filter.EVERY_DOCUMENT : Filter.NOTHING;
            if (members.size() == 1)
                return members.get(0);
            return new Filter.Group(isConjunction ? Filter.Kind.AND : Filter.Kind.OR, members);
        }
    }
}
