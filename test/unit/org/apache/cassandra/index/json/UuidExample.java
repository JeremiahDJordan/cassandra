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
 * Conditions and the values they accept among the UUIDs, strings and arrays of the random tables.
 */
public final class UuidExample
{
    public static final String TEXT = "\"81234567-89ab-cdef-0123-456789abcdef\"";
    public static final String UUID = "{\"$uuid\":" + TEXT + "}";
    public static final String FIRST = "{\"$uuid\":\"01234567-89ab-cdef-0123-456789abcdef\"}";
    public static final String BOTH = "[" + UUID + "," + TEXT + "]";
    /** In ascending sort order. */
    public static final List<String> VALUES = List.of(TEXT, BOTH, FIRST, UUID);
    private static final List<Object> ORDER = VALUES.stream().map(JsonUtils::decodeJson).collect(Collectors.toList());

    public static final List<UuidExample> CONDITIONS = List.of(
        new UuidExample("$eq", UUID, UUID, BOTH),
        new UuidExample("$eq", TEXT, TEXT, BOTH),
        new UuidExample("$ne", UUID, UUID, BOTH),
        new UuidExample("$nin", "[" + UUID + "," + FIRST + "]", UUID, FIRST, BOTH),
        new UuidExample("$in", "[" + UUID + "," + FIRST + "]", UUID, FIRST, BOTH),
        new UuidExample("$all", BOTH, BOTH),
        new UuidExample("$lt", UUID, FIRST),
        new UuidExample("$lte", UUID, FIRST, UUID),
        new UuidExample("$gt", FIRST, UUID),
        new UuidExample("$gte", UUID, UUID),
        new UuidExample("$elemMatch", "{\"$gt\":" + FIRST + ",\"$lte\":" + UUID + "}", BOTH),
        new UuidExample("$elemMatch", "{\"$gt\":" + UUID + "}"),
        new UuidExample("$elemMatch", "{\"$gte\":" + TEXT + ",\"$lte\":" + TEXT + "}", BOTH),
        new UuidExample("$like", "\"81234567%\"", TEXT, BOTH),
        new UuidExample("$like", "\"%4567-89ab%\"", TEXT, BOTH),
        new UuidExample("$fuzzy", TEXT, TEXT, BOTH));

    public final String operator;
    private final String operand;
    private final Set<Object> matching;

    private UuidExample(String operator, String operand, String... matching)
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
