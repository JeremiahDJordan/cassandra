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

import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.PathLookup;
import org.apache.cassandra.index.json.query.Filter;

/**
 * Whether one element of an array satisfies a filter, prepared to test many documents.
 */
final class ElementCondition
{
    private final PathLookup path;
    @Nullable
    private final JsonValue.Kind asked;
    private final Test filter;
    private final boolean isNegated;

    private interface Test
    {
        boolean matches(JsonValue element);
    }

    ElementCondition(Filter.ElementMatch match)
    {
        path = new PathLookup(match.segments());
        asked = match.asked();
        filter = test(match.filter());
        isNegated = match.isNegated();
    }

    /**
     * @param document or an element of an array that the condition is in
     */
    boolean matches(JsonValue document)
    {
        return hasElement(path.find(document)) != isNegated;
    }

    private boolean hasElement(@Nullable JsonValue value)
    {
        if (value == null || value.kind() != JsonValue.Kind.ARRAY)
            return false;
        ArrayValue array = (ArrayValue) value;
        for (int i = 0; i < array.size(); i++)
        {
            JsonValue element = array.element(i);
            if ((asked == null || element.kind() == asked) && filter.matches(element))
                return true;
        }
        return false;
    }

    private static Test test(Filter filter)
    {
        switch (filter.kind())
        {
            case EVERY_DOCUMENT:
                return element -> true;
            case AND:
            case OR:
                List<Filter> members = ((Filter.Group) filter).members();
                Test[] tests = new Test[members.size()];
                for (int i = 0; i < tests.length; i++)
                    tests[i] = test(members.get(i));
                boolean isAnd = filter.kind() == Filter.Kind.AND;
                return element -> matches(tests, isAnd, element);
            case CONDITION:
                return new PathCondition((Filter.Condition) filter)::matches;
            case ELEMENTS:
                return new ElementCondition((Filter.ElementMatch) filter)::matches;
            default:
                throw new IllegalArgumentException("Not a filter for an element: " + filter.kind());
        }
    }

    private static boolean matches(Test[] tests, boolean isAnd, JsonValue element)
    {
        for (Test test : tests)
        {
            if (test.matches(element) != isAnd)
                return !isAnd;
        }
        return isAnd;
    }
}
