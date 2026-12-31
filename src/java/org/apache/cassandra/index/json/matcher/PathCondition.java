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

package org.apache.cassandra.index.json.matcher;

import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Deque;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.geo.PointArea;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.model.PathLookup;
import org.apache.cassandra.index.json.pattern.StringPattern;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.query.Operator;

/**
 * An operator on the value at a path of a document, {@code _id} excepted.
 */
final class PathCondition
{
    private static final JsonValue[] NO_LITERALS = new JsonValue[0];

    private final PathLookup path;
    /** Whether it is about an element itself, which isn't looked into if it is an array. */
    private final boolean isOfElement;
    private final Operator operator;
    /** Sorted, each once. */
    private final JsonValue[] literals;
    private final boolean hasScalar;
    /** {@code null} unless the operator has one. */
    @Nullable
    private final StringPattern pattern;
    @Nullable
    private final PointArea area;
    private final List<Operator> ranges;
    private final List<JsonValue> bounds;

    PathCondition(Filter.Condition condition)
    {
        path = new PathLookup(condition.segments());
        isOfElement = condition.segments().isEmpty();
        operator = condition.operator();
        literals = sortedOnce(condition.literals());
        boolean hasScalar = false;
        for (JsonValue literal : literals)
            hasScalar |= !literal.isContainer();
        this.hasScalar = hasScalar;
        pattern = operator.isPattern() ? condition.pattern() : null;
        area = operator == Operator.GEO_WITHIN || operator == Operator.NOT_GEO_WITHIN ? condition.area() : null;
        ranges = condition.ranges();
        bounds = condition.literals();
    }

    private static JsonValue[] sortedOnce(List<JsonValue> literals)
    {
        int size = literals.size();
        if (size == 0)
            return NO_LITERALS;
        JsonValue[] array = literals.toArray(new JsonValue[size]);
        if (size == 1)
            return array;
        Arrays.sort(array, ValueOrder::compare);
        int unique = 1;
        for (int i = 1; i < size; i++)
        {
            if (ValueOrder.compare(array[unique - 1], array[i]) != 0)
                array[unique++] = array[i];
        }
        return unique == size ? array : Arrays.copyOf(array, unique);
    }

    boolean matches(JsonValue document)
    {
        if (!path.hasSeveral())
            return matches(path.find(document), operator);
        // a negation is for the documents in which no value matches
        boolean isNegation = operator.isNegation();
        Operator positive = isNegation ? operator.negation() : operator;
        return path.anyMatch(document, value -> matches(value, positive)) != isNegation;
    }

    private boolean matches(@Nullable JsonValue value, Operator operator)
    {
        switch (operator)
        {
            case GT:
            case GTE:
            case LT:
            case LTE:
                return isInRange(value, operator, literals[0]);
            case NOT_GT:
            case NOT_GTE:
            case NOT_LT:
            case NOT_LTE:
                return !isInRange(value, operator.negation(), literals[0]);
            case EQ:
            case IN:
                return isIn(value);
            case NE:
            case NOT_IN:
                return !isIn(value);
            case ALL:
                return hasAll(value);
            case NOT_ALL:
                return !hasAll(value);
            case EXISTS:
                return value != null;
            case NOT_EXISTS:
                return value == null;
            case NULL:
                return value != null && value.kind() == JsonValue.Kind.NULL;
            case NOT_NULL:
                return value == null || value.kind() != JsonValue.Kind.NULL;
            case HAS_VALUE:
                return hasValue(value);
            case NOT_HAS_VALUE:
                return !hasValue(value);
            case SIZE:
                return hasSize(value);
            case NOT_SIZE:
                return !hasSize(value);
            case ELEM_MATCH:
                return hasElement(value);
            case NOT_ELEM_MATCH:
                return !hasElement(value);
            case LIKE:
            case FUZZY:
            case REGEXP:
                return matchesPattern(value);
            case NOT_LIKE:
            case NOT_FUZZY:
            case NOT_REGEXP:
                return !matchesPattern(value);
            case GEO_WITHIN:
                return isInArea(value);
            case NOT_GEO_WITHIN:
                return !isInArea(value);
            default:
                throw new IllegalStateException("Unknown operator " + operator);
        }
    }

    private boolean isIn(@Nullable JsonValue value)
    {
        return value != null && (find(value) >= 0 || hasScalarElement(value));
    }

    /**
     * @return whether the value is an array and one of its elements is equal to a scalar literal, null included
     */
    private boolean hasScalarElement(JsonValue value)
    {
        if (!hasScalar || isOfElement || value.kind() != JsonValue.Kind.ARRAY)
            return false;
        ArrayValue array = (ArrayValue) value;
        for (int i = 0; i < array.size(); i++)
        {
            JsonValue element = array.element(i);
            if (!element.isContainer() && find(element) >= 0)
                return true;
        }
        return false;
    }

    private boolean hasAll(@Nullable JsonValue value)
    {
        if (value == null)
            return false;
        if (value.kind() != JsonValue.Kind.ARRAY)
            return literals.length == 1 && !value.isContainer() && find(value) >= 0;

        ArrayValue array = (ArrayValue) value;
        if (array.size() < literals.length)
            return false;
        boolean[] found = new boolean[literals.length];
        int missing = literals.length;
        for (int i = 0; i < array.size() && missing > 0; i++)
        {
            int position = find(array.element(i));
            if (position >= 0 && !found[position])
            {
                found[position] = true;
                missing--;
            }
        }
        return missing == 0;
    }

    private boolean matchesPattern(@Nullable JsonValue value)
    {
        if (value == null)
            return false;
        if (value.kind() != JsonValue.Kind.ARRAY)
            return value.kind() == JsonValue.Kind.STRING && pattern.matches(((TextValue) value).text());
        if (isOfElement)
            return false;
        ArrayValue array = (ArrayValue) value;
        for (int i = 0; i < array.size(); i++)
        {
            JsonValue element = array.element(i);
            if (element.kind() == JsonValue.Kind.STRING && pattern.matches(((TextValue) element).text()))
                return true;
        }
        return false;
    }

    private boolean isInArea(@Nullable JsonValue value)
    {
        if (value == null)
            return false;
        if (value.kind() != JsonValue.Kind.ARRAY)
            return area.contains(value);
        if (isOfElement)
            return false;
        ArrayValue array = (ArrayValue) value;
        for (int i = 0; i < array.size(); i++)
        {
            if (area.contains(array.element(i)))
                return true;
        }
        return false;
    }

    /**
     * @return the position of the literal that is equal to the value, or a negative value when absent
     */
    private int find(JsonValue value)
    {
        return Arrays.binarySearch(literals, value, ValueOrder::compare);
    }

    /**
     * @return whether the value is something other than null, or has such a value in it
     */
    private static boolean hasValue(@Nullable JsonValue value)
    {
        if (value == null || !value.isContainer())
            return value != null && value.kind() != JsonValue.Kind.NULL;
        Deque<JsonValue> containers = new ArrayDeque<>();
        containers.add(value);
        while (!containers.isEmpty())
        {
            JsonValue container = containers.poll();
            for (int i = 0; i < container.size(); i++)
            {
                JsonValue member = container.kind() == JsonValue.Kind.ARRAY ? ((ArrayValue) container).element(i) : ((ObjectValue) container).value(i);
                if (member.isContainer())
                    containers.add(member);
                else if (member.kind() != JsonValue.Kind.NULL)
                    return true;
            }
        }
        return false;
    }

    private boolean hasElement(@Nullable JsonValue value)
    {
        if (value == null || value.kind() != JsonValue.Kind.ARRAY)
            return false;
        ArrayValue array = (ArrayValue) value;
        for (int i = 0; i < array.size(); i++)
        {
            boolean isWanted = !ranges.isEmpty() || find(array.element(i)) >= 0;
            for (int range = 0; range < ranges.size() && isWanted; range++)
                isWanted = isInRange(array.element(i), ranges.get(range), bounds.get(range));
            if (isWanted)
                return true;
        }
        return false;
    }

    private static boolean isInRange(@Nullable JsonValue value, Operator operator, JsonValue bound)
    {
        if (value == null || !ValueOrder.haveSameType(value, bound))
            return false;
        if (value.kind() == JsonValue.Kind.NUMBER && ((NumberValue) value).canonical() == null)
            return false;
        return accepts(operator, ValueOrder.compare(value, bound));
    }

    /**
     * @param order the result of the comparison of a value with the bound of the range
     */
    static boolean accepts(Operator range, int order)
    {
        switch (range)
        {
            case GT:
                return order > 0;
            case GTE:
                return order >= 0;
            case LT:
                return order < 0;
            case LTE:
                return order <= 0;
            default:
                throw new IllegalArgumentException("Not a range: " + range);
        }
    }

    private boolean hasSize(@Nullable JsonValue value)
    {
        if (value == null || value.kind() != JsonValue.Kind.ARRAY)
            return false;
        if (ranges.isEmpty())
            return compareSize(value, bounds.get(0)) == 0;
        for (int range = 0; range < ranges.size(); range++)
        {
            if (!accepts(ranges.get(range), compareSize(value, bounds.get(range))))
                return false;
        }
        return true;
    }

    private static int compareSize(JsonValue array, JsonValue size)
    {
        return Long.compare(array.size(), (Long) ((NumberValue) size).canonical());
    }
}
