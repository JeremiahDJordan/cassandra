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
}
