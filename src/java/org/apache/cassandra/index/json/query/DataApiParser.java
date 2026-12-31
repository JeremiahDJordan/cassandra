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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.SpecialNames;
import org.apache.cassandra.index.json.model.ValuePath;
import org.apache.cassandra.schema.ColumnMetadata;

import static org.apache.cassandra.index.json.query.SearchWriter.and;
import static org.apache.cassandra.index.json.query.SearchWriter.condition;
import static org.apache.cassandra.index.json.query.SearchWriter.not;
import static org.apache.cassandra.index.json.query.SearchWriter.or;
import static org.apache.cassandra.index.json.query.SearchWriter.value;

/** Writes a Data API filter and sort as one expression for the index. */
final class DataApiParser extends SearchParser
{
    private static final Map<String, String> OPPOSITE = Map.of("$gt", "$lte", "$gte", "$lt", "$lt", "$gte", "$lte", "$gt");

    DataApiParser(Supplier<ColumnMetadata> vectorColumn, int limit, boolean count)
    {
        super(vectorColumn, limit, count);
    }

    @Override
    ByteBuffer translate(ObjectValue root, List<String> conditions, String order, boolean hasOrdering)
    {
        List<String> all = new ArrayList<>(conditions);
        for (int i = 0; i < root.size(); i++)
        {
            String key = root.name(i);
            JsonValue member = root.value(i);
            switch (key)
            {
                case "filter":
                    ObjectValue filter = asObject(member, key);
                    if (filter.size() > 0)
                        all.add(filter(filter, key, 0, false));
                    break;
                case "sort":
                    String sort = sort(asObject(member, key));
                    if (sort != null && (order != null || hasOrdering))
                        throw new InvalidRequestException(JsonExpression.TWO_ORDERS);
                    order = sort == null ? order : sort;
                    break;
                case "projection":
                    throw error(key, "Select the columns in CQL instead of using projection");
                case "limit":
                    throw error(key, "Use LIMIT in CQL instead of limit");
                case "skip":
                    throw error(key, "Use OFFSET in CQL instead of skip");
                case "includeSimilarity":
                    throw error(key, "Select score() in CQL instead of using includeSimilarity");
                case "options":
                    throw error(key, "Use LIMIT, OFFSET and score() in CQL instead of options");
                case "aggs":
                case "aggregations":
                    throw error(key, key + " is not supported. FACET in CQL counts the values of columns");
                case "pageState":
                    throw error(key, "Use the paging state of the CQL driver");
                default:
                    throw error(key, "Unknown key. Use an OpenSearch query or a Data API filter in expr()");
            }
        }
        return SearchWriter.expression(all.isEmpty() ? null : and(all), order);
    }

    private String filter(JsonValue value, String at, int depth, boolean negated)
    {
        checkDepth(depth, at);
        ObjectValue fields = asObject(value, at);
        if (fields.size() == 0)
            throw error(at, "Expected a non-empty filter");
        List<String> parts = new ArrayList<>();
        for (int i = 0; i < fields.size(); i++)
        {
            String name = fields.name(i);
            String place = at + '.' + name;
            JsonValue operand = fields.value(i);
            switch (name)
            {
                case "$not":
                    parts.add(filter(operand, place, depth + 1, !negated));
                    break;
                case "$and":
                case "$or":
                    if (!(operand instanceof ArrayValue) || operand.size() == 0)
                        throw error(place, "Expected a non-empty array of filters");
                    List<String> group = new ArrayList<>();
                    for (int j = 0; j < operand.size(); j++)
                        group.add(filter(((ArrayValue) operand).element(j), place + '[' + j + ']', depth + 1, negated));
                    parts.add(name.equals("$or") != negated ? or(group) : and(group));
                    break;
                default:
                    String path = path(name, place);
                    if (operand instanceof ObjectValue && hasOperators((ObjectValue) operand))
                    {
                        ObjectValue operators = (ObjectValue) operand;
                        for (int j = 0; j < operators.size(); j++)
                            parts.add(compare(path, operators.name(j), operators.value(j), place + '.' + operators.name(j), negated));
                    }
                    else
                        parts.add(compare(path, "$eq", operand, place, negated));
            }
        }
        return negated ? or(parts) : and(parts);
    }

    private static boolean hasOperators(ObjectValue object)
    {
        for (int i = 0; i < object.size(); i++)
            if (object.name(i).startsWith("$"))
                return true;
        return false;
    }

    private String compare(String path, String operator, JsonValue operand, String at, boolean negated)
    {
        countClause(at);
        boolean id = path.equals(SpecialNames.ID);
        String argument;
        switch (operator)
        {
            case "$eq":
            case "$ne":
                if (!id && operand.kind() == Kind.NULL)
                    return condition(path, "$null", Boolean.toString(operator.equals("$eq") != negated));
                return condition(path, operator.equals("$eq") != negated ? "$eq" : "$ne", literal(operand, at, id));
            case "$gt":
            case "$gte":
            case "$lt":
            case "$lte":
                if (operand.isContainer() || operand.kind() == Kind.NULL)
                    throw error(at, "Expected a non-null scalar value");
                // The opposite range still needs a value of the right type.
                return condition(path, negated ? OPPOSITE.get(operator) : operator, literal(operand, at, id));
            case "$exists":
                return condition(path, operator, Boolean.toString(bool(operand, at) != negated));
            case "$size":
                Number size = number(operand, at);
                if (!(size instanceof Long) || size.longValue() < 0 || size.longValue() > Integer.MAX_VALUE)
                    throw error(at, "Expected a non-negative integer");
                argument = value(operand);
                break;
            case "$all":
            case "$in":
            case "$nin":
                checkList(operand, at, FilterLimits.DEFAULT.maxInValues);
                if (operator.equals("$all") && operand.size() == 0)
                    throw error(at, "Expected a non-empty array of values");
                List<String> values = new ArrayList<>(operand.size());
                for (int i = 0; i < operand.size(); i++)
                    values.add(literal(((ArrayValue) operand).element(i), at + '[' + i + ']', id));
                argument = SearchWriter.list(values);
                if (!operator.equals("$all"))
                    return condition(path, operator.equals("$in") != negated ? "$in" : "$nin", argument);
                break;
            case "$not":
                throw error(at, "$not goes around a condition with its field, as in {\"$not\": {\"price\": {\"$gt\": 20}}}");
            default:
                throw unknown(at);
        }
        if (id)
            throw error(at, operator + " is not supported on _id");
        String test = condition(path, operator, argument);
        return negated ? not(test) : test;
    }

    private static String literal(JsonValue value, String at, boolean id)
    {
        if (id && (value.isContainer() || value.kind() == Kind.NULL))
            throw error(at, "Expected a non-null partition key for _id");
        return SearchWriter.value(value, (path, item) -> {
            if (!path.isRoot() && !path.isElement() && (path.segment().startsWith("$") || path.segment().isEmpty()))
                throw error(place(at, path), "Invalid member name in a value");
            if (item.kind() == Kind.BINARY)
                throw error(place(at, path), "$binary is not accepted in a filter");
            if (item.kind() == Kind.NUMBER)
                number(item, place(at, path));
        });
    }

    private static String place(String at, ValuePath path)
    {
        return path.isRoot() ? at : at + '.' + path.escaped();
    }

    private static InvalidRequestException unknown(String at)
    {
        return error(at, "Unknown operator. Use an OpenSearch query or a Data API filter in expr()");
    }

    private static String path(String name, String at)
    {
        if (name.startsWith("$"))
            throw unknown(at);
        try
        {
            List<String> segments = EscapedPaths.split(name);
            if (segments.size() > 1 && segments.get(0).equals(SpecialNames.ID))
                throw new InvalidRequestException("A path can't go below _id");
            if (segments.contains(EscapedPaths.EACH))
                throw new InvalidRequestException("Each object of an array can't be in a path");
            return SearchWriter.path(segments);
        }
        catch (IllegalArgumentException | InvalidRequestException e)
        {
            throw error(at, e.getMessage());
        }
    }

    private String sort(ObjectValue fields)
    {
        if (fields.size() == 0)
            return null;
        if (fields.size() > SortOrder.MAX_FIELDS)
            throw error("sort", "More than " + SortOrder.MAX_FIELDS + " sort fields");
        String[] members = new String[2 * fields.size()];
        for (int i = 0; i < fields.size(); i++)
        {
            String name = fields.name(i);
            String at = "sort." + name;
            JsonValue direction = fields.value(i);
            if (name.equals("$vector"))
            {
                if (fields.size() != 1)
                    throw error(at, "$vector cannot have other sort fields");
                if (count)
                    throw error(at, "count(*) is not supported with $vector");
                return vector(direction, null, at, at);
            }
            if (name.equals(SpecialNames.ID))
                throw error(at, "A sort on _id is not supported");
            members[2 * i] = path(name, at);
            if (direction.kind() != Kind.NUMBER || Math.abs(number(direction, at).doubleValue()) != 1)
                throw error(at, "Expected 1 or -1");
            members[2 * i + 1] = value(direction);
        }
        return SearchWriter.object(members);
    }
}
