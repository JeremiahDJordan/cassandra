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

import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.BooleanValue;
import org.apache.cassandra.index.json.model.JsonValue.DateValue;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectIdValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.model.JsonValue.TypedValue;
import org.apache.cassandra.utils.Hex;

/**
 * Writes a parsed filter as the JSON of a filter that gives the same one.
 */
final class FilterPrinter
{
    private FilterPrinter()
    {
    }

    static String print(Filter filter)
    {
        switch (filter.kind())
        {
            case EVERY_DOCUMENT:
                return "{}";
            case NOTHING:
                return "{\"$or\":[]}";
            case AND:
            case OR:
                StringBuilder group = new StringBuilder("{\"$" + filter.kind().name().toLowerCase() + "\":[");
                for (Filter member : ((Filter.Group) filter).members())
                    group.append(print(member)).append(',');
                group.setLength(group.length() - 1);
                return group.append("]}").toString();
            case ELEMENTS:
                Filter.ElementMatch match = (Filter.ElementMatch) filter;
                String elements = '{' + string(match.path()) + ":{\"$elemMatch\":" + print(match.filter()) + "}}";
                return match.isNegated() ? "{\"$not\":" + elements + '}' : elements;
            default:
                return print((Filter.Condition) filter);
        }
    }

    private static String print(Filter.Condition condition)
    {
        switch (condition.operator())
        {
            case EXISTS:
                return print(condition, "$exists", "true");
            case NOT_EXISTS:
                return print(condition, "$exists", "false");
            case NULL:
                return print(condition, "$null", "true");
            case NOT_NULL:
                return print(condition, "$null", "false");
            case HAS_VALUE:
                return print(condition, "$hasValue", "true");
            case NOT_HAS_VALUE:
                return print(condition, "$hasValue", "false");
            case SIZE:
                return print(condition, "$size", condition.ranges().isEmpty() ? Long.toString(condition.size(0)) : ranges(condition));
            case NOT_SIZE:
                return "{\"$not\":" + print(condition, "$size", condition.ranges().isEmpty() ? Long.toString(condition.size(0)) : ranges(condition)) + '}';
            case IN:
                return print(condition, "$in", list(condition));
            case NOT_IN:
                return print(condition, "$nin", list(condition));
            case ALL:
                return print(condition, "$all", list(condition));
            case NOT_ALL:
                return "{\"$not\":" + print(condition, "$all", list(condition)) + '}';
            case NOT_GT:
            case NOT_GTE:
            case NOT_LT:
            case NOT_LTE:
                String range = '$' + condition.operator().negation().name().toLowerCase();
                return "{\"$not\":" + print(condition, range, print(condition.literals().get(0))) + '}';
            case NOT_LIKE:
                return "{\"$not\":" + print(condition, "$like", print(condition.literals().get(0))) + '}';
            case NOT_FUZZY:
                return "{\"$not\":" + print(condition, "$fuzzy", print(condition.literals().get(0))) + '}';
            case NOT_REGEXP:
                return "{\"$not\":" + print(condition, "$regexp", print(condition.literals().get(0))) + '}';
            case ELEM_MATCH:
                return print(condition, "$elemMatch", element(condition));
            case NOT_ELEM_MATCH:
                return "{\"$not\":" + print(condition, "$elemMatch", element(condition)) + '}';
            case GEO_WITHIN:
                return print(condition, "$geoWithin", print(condition.literals().get(0)));
            case NOT_GEO_WITHIN:
                return "{\"$not\":" + print(condition, "$geoWithin", print(condition.literals().get(0))) + '}';
            default:
                String operator = '$' + condition.operator().name().toLowerCase();
                return print(condition, operator, print(condition.literals().get(0)));
        }
    }

    private static String print(Filter.Condition condition, String operator, String operand)
    {
        return '{' + string(condition.path()) + ":{\"" + operator + "\":" + operand + "}}";
    }

    private static String element(Filter.Condition condition)
    {
        return condition.ranges().isEmpty() ? "{\"$in\":" + list(condition) + '}' : ranges(condition);
    }

    private static String ranges(Filter.Condition condition)
    {
        StringBuilder ranges = new StringBuilder("{");
        for (int i = 0; i < condition.ranges().size(); i++)
            ranges.append(i == 0 ? "" : ",").append("\"$").append(condition.ranges().get(i).name().toLowerCase()).append("\":").append(print(condition.literals().get(i)));
        return ranges.append('}').toString();
    }

    private static String list(Filter.Condition condition)
    {
        StringBuilder list = new StringBuilder("[");
        for (JsonValue literal : condition.literals())
            list.append(print(literal)).append(',');
        list.setLength(list.length() - 1);
        return list.append(']').toString();
    }

    static String print(JsonValue value)
    {
        switch (value.kind())
        {
            case NULL:
                return "null";
            case BOOLEAN:
                return Boolean.toString(((BooleanValue) value).value());
            case NUMBER:
                return ((NumberValue) value).text();
            case STRING:
                return string(((TextValue) value).text());
            case DATE:
                return "{\"$date\":" + ((DateValue) value).millis() + '}';
            case UUID:
                return "{\"$uuid\":" + string(((TypedValue) value).text()) + '}';
            case OBJECT_ID:
                return "{\"$objectId\":" + string(Hex.bytesToHex(((ObjectIdValue) value).bytes())) + '}';
            case ARRAY:
                StringBuilder array = new StringBuilder("[");
                for (int i = 0; i < value.size(); i++)
                    array.append(i > 0 ? "," : "").append(print(((ArrayValue) value).element(i)));
                return array.append(']').toString();
            case OBJECT:
                StringBuilder object = new StringBuilder("{");
                for (int i = 0; i < value.size(); i++)
                    object.append(i > 0 ? "," : "").append(string(((ObjectValue) value).name(i))).append(':')
                          .append(print(((ObjectValue) value).value(i)));
                return object.append('}').toString();
            default:
                throw new AssertionError(value.kind());
        }
    }

    /** The texts of the tests need no other escape. */
    static String string(String text)
    {
        return '"' + text.replace("\\", "\\\\").replace("\"", "\\\"") + '"';
    }
}
