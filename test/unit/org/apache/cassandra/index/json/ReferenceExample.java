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

package org.apache.cassandra.index.json;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.cassandra.utils.JsonUtils;

/**
 * Conditions and the values they accept among the UUIDs, object ids, strings and arrays of the random tables.
 */
public final class ReferenceExample
{
    public static final String UUID_TEXT = "\"81234567-89ab-cdef-0123-456789abcdef\"";
    public static final String UUID = "{\"$uuid\":" + UUID_TEXT + "}";
    public static final String FIRST_UUID = "{\"$uuid\":\"01234567-89ab-cdef-0123-456789abcdef\"}";
    public static final String OBJECT_ID_TEXT = "\"8123456789abcdef01234567\"";
    public static final String OBJECT_ID = "{\"$objectId\":" + OBJECT_ID_TEXT + "}";
    public static final String FIRST_OBJECT_ID = "{\"$objectId\":\"0123456789abcdef01234567\"}";
    public static final String ARRAY = "[" + UUID + "," + OBJECT_ID + "," + UUID_TEXT + "]";
    public static final List<String> SCALARS = List.of(UUID, UUID_TEXT, OBJECT_ID, OBJECT_ID_TEXT);
    /** In ascending sort order. */
    public static final List<String> VALUES = List.of(UUID_TEXT, OBJECT_ID_TEXT, ARRAY, FIRST_UUID, UUID, FIRST_OBJECT_ID, OBJECT_ID);
    private static final List<Object> ORDER = VALUES.stream().map(JsonUtils::decodeJson).collect(Collectors.toList());

    public static final List<ReferenceExample> CONDITIONS = List.of(
        new ReferenceExample("$eq", UUID, UUID, ARRAY),
        new ReferenceExample("$eq", UUID_TEXT, UUID_TEXT, ARRAY),
        new ReferenceExample("$eq", OBJECT_ID, OBJECT_ID, ARRAY),
        new ReferenceExample("$eq", OBJECT_ID_TEXT, OBJECT_ID_TEXT),
        new ReferenceExample("$ne", UUID, UUID, ARRAY),
        new ReferenceExample("$ne", OBJECT_ID, OBJECT_ID, ARRAY),
        new ReferenceExample("$nin", "[" + UUID + "," + OBJECT_ID + "]", UUID, OBJECT_ID, ARRAY),
        new ReferenceExample("$in", "[" + UUID + "," + OBJECT_ID + "]", UUID, OBJECT_ID, ARRAY),
        new ReferenceExample("$all", ARRAY, ARRAY),
        new ReferenceExample("$all", "[" + OBJECT_ID + "," + OBJECT_ID_TEXT + "]"),
        new ReferenceExample("$lt", UUID, FIRST_UUID),
        new ReferenceExample("$lte", UUID, FIRST_UUID, UUID),
        new ReferenceExample("$gt", FIRST_UUID, UUID),
        new ReferenceExample("$gte", UUID, UUID),
        new ReferenceExample("$lt", OBJECT_ID, FIRST_OBJECT_ID),
        new ReferenceExample("$lte", OBJECT_ID, FIRST_OBJECT_ID, OBJECT_ID),
        new ReferenceExample("$gt", FIRST_OBJECT_ID, OBJECT_ID),
        new ReferenceExample("$gte", OBJECT_ID, OBJECT_ID),
        new ReferenceExample("$elemMatch", "{\"$gt\":" + FIRST_UUID + ",\"$lte\":" + UUID + "}", ARRAY),
        new ReferenceExample("$elemMatch", "{\"$gt\":" + UUID + "}"),
        new ReferenceExample("$elemMatch", "{\"$gte\":" + UUID_TEXT + ",\"$lte\":" + UUID_TEXT + "}", ARRAY),
        new ReferenceExample("$elemMatch", "{\"$gt\":" + FIRST_OBJECT_ID + ",\"$lte\":" + OBJECT_ID + "}", ARRAY),
        new ReferenceExample("$like", "\"81234567%\"", UUID_TEXT, OBJECT_ID_TEXT, ARRAY),
        new ReferenceExample("$like", "\"%4567-89ab%\"", UUID_TEXT, ARRAY),
        new ReferenceExample("$fuzzy", UUID_TEXT, UUID_TEXT, ARRAY),
        new ReferenceExample("$fuzzy", OBJECT_ID_TEXT, OBJECT_ID_TEXT),
        new ReferenceExample("$regexp", "\"81234567.*\"", UUID_TEXT, OBJECT_ID_TEXT, ARRAY),
        new ReferenceExample("$regexp", "\".*4567-89ab.*\"", UUID_TEXT, ARRAY));

    public final String operator;
    private final String operand;
    private final Set<Object> matching;

    private ReferenceExample(String operator, String operand, String... matching)
    {
        this.operator = operator;
        this.operand = operand;
        this.matching = Arrays.stream(matching).map(JsonUtils::decodeJson).collect(Collectors.toSet());
    }

    public String filter(String path)
    {
        return "{\"" + path + "\": {\"" + operator + "\": " + operand + "}}";
    }

    public boolean matches(String document, String path)
    {
        boolean found = matching.contains(value(document, path));
        return operator.equals("$ne") || operator.equals("$nin") ? !found : found;
    }

    static int rank(String document)
    {
        return ORDER.indexOf(value(document, "ref"));
    }

    private static Object value(String document, String path)
    {
        Object value = JsonUtils.decodeJson(document);
        for (String name : path.split("\\."))
            value = value instanceof Map ? ((Map<?, ?>) value).get(name) : null;
        return value;
    }
}
