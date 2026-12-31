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

import java.util.List;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;

/**
 * Finds the value at a path: in an object by the name of a member, in an array by a position in its canonical form. In anything else it is missing.
 */
public final class PathLookup
{
    private final String[] segments;
    /** The array position that each segment addresses, or -1. */
    private final int[] positions;

    /**
     * @param segments of the path, without escapes
     */
    public PathLookup(List<String> segments)
    {
        this.segments = segments.toArray(new String[0]);
        positions = new int[this.segments.length];
        for (int i = 0; i < positions.length; i++)
            positions[i] = EscapedPaths.arrayPosition(this.segments[i]);
    }

    /**
     * @return the value at the path, or {@code null} when it is missing
     */
    @Nullable
    public JsonValue find(@Nullable JsonValue document)
    {
        JsonValue value = document;
        for (int i = 0; i < segments.length && value != null; i++)
        {
            if (value.kind() == JsonValue.Kind.OBJECT)
                value = ((ObjectValue) value).get(segments[i]);
            else if (value.kind() == JsonValue.Kind.ARRAY && positions[i] >= 0 && positions[i] < value.size())
                value = ((ArrayValue) value).element(positions[i]);
            else
                value = null;
        }
        return value;
    }

    /**
     * Visits each value at the path, going through arrays of objects at steps that don't name a position.
     *
     * @param test stops when it returns {@code true}
     * @return whether {@code test} returned {@code true} for any value
     */
    public boolean anyMatch(@Nullable JsonValue document, Predicate<JsonValue> test)
    {
        return anyMatch(document, 0, test);
    }

    private boolean anyMatch(@Nullable JsonValue value, int from, Predicate<JsonValue> test)
    {
        for (int i = from; i < segments.length && value != null; i++)
        {
            if (value.kind() == JsonValue.Kind.OBJECT)
                value = ((ObjectValue) value).get(segments[i]);
            else if (value.kind() == JsonValue.Kind.ARRAY)
            {
                ArrayValue array = (ArrayValue) value;
                if (positions[i] >= 0)
                    value = positions[i] < array.size() ? array.element(positions[i]) : null;
                else
                {
                    for (int j = 0; j < array.size(); j++)
                    {
                        JsonValue element = array.element(j);
                        if (element.kind() == JsonValue.Kind.OBJECT)
                        {
                            JsonValue member = ((ObjectValue) element).get(segments[i]);
                            if (member != null && anyMatch(member, i + 1, test))
                                return true;
                        }
                    }
                    return false;
                }
            }
            else
                return false;
        }
        return value != null && test.test(value);
    }
}
