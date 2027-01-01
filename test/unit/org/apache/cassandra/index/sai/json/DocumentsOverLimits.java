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

package org.apache.cassandra.index.sai.json;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.apache.cassandra.index.json.JsonTableModel.Query;
import org.apache.cassandra.index.json.query.SortOrder;

/**
 * Documents that a JSON index refuses to write, but that can be in a table from before the index, and queries for what they have.
 */
public final class DocumentsOverLimits
{
    private static final int ELEMENTS = 100_001;
    private static final String LONG_NAME = "p".repeat(1100);
    /** So many elements with a path of this length have more characters in their paths than the index takes. */
    private static final String NAME_OF_MANY = "m".repeat(950);
    private static final int ELEMENTS_WITH_LONG_PATHS = 10_600;

    private DocumentsOverLimits()
    {
    }

    /**
     * @return the documents that are too deep for a write, or have more than 2,000 members, 1,000 elements of an array or 10,000 values, all of whose values the index has
     */
    public static Map<String, String> whole()
    {
        Map<String, String> documents = new LinkedHashMap<>();
        documents.put("members", document(1, IntStream.range(0, 2100).mapToObj(i -> "\"m" + i + "\": " + i).collect(Collectors.joining(", "))));
        documents.put("array", document(2, "\"list\": " + numbers(1100, 1050)));
        documents.put("deep", document(3, nested(20)));
        documents.put("values", document(4, "\"lists\": [" + IntStream.range(0, 12).mapToObj(i -> numbers(1000, i)).collect(Collectors.joining(", ")) + ']'));
        documents.put("many", document(7, "\"list\": " + numbers(ELEMENTS, 77777)));
        return documents;
    }

    /**
     * @return the documents of which the index doesn't have all values
     */
    public static Map<String, String> notWhole()
    {
        Map<String, String> documents = new LinkedHashMap<>();
        documents.put("deepest", document(5, nested(120)));
        documents.put("path", document(6, '"' + LONG_NAME + "\": {\"q\": 1}"));
        documents.put("paths", document(8, '"' + NAME_OF_MANY + "\": " + numbers(ELEMENTS_WITH_LONG_PATHS, 88888)));
        return documents;
    }

    /** The number {@code z} comes after all else. */
    private static String document(int n, String members)
    {
        return "{\"kind\": \"x\", \"n\": " + n + ", " + members + ", \"z\": " + (100 - n) + '}';
    }

    private static String numbers(int count, int last)
    {
        return IntStream.range(0, count).mapToObj(i -> i == count - 1 ? Integer.toString(last) : "0").collect(Collectors.joining(",", "[", "]"));
    }

    private static String nested(int levels)
    {
        return "\"d\": " + "{\"d\": ".repeat(levels - 1) + levels + "}".repeat(levels - 1);
    }

    private static String nestedPath(int levels)
    {
        return "d" + ".d".repeat(levels - 1);
    }

    public static List<Query> queries()
    {
        List<String> filters = new ArrayList<>();
        filters.add(null);
        filters.add("{}");
        filters.add("{\"kind\": \"x\"}");
        filters.add("{\"kind\": {\"$ne\": \"x\"}}");
        filters.add("{\"n\": {\"$gte\": 4}}");
        filters.add("{\"z\": {\"$lt\": 95}, \"kind\": \"x\"}");
        filters.add("{\"$or\": [{\"z\": 93}, {\"kind\": \"y\"}]}");
        filters.add("{\"lists.11.999\": 11}");
        for (String value : new String[]{ "\"m2050\": 2050", "\"list\": 1050", "\"list\": 77777", "\"list." + (ELEMENTS - 1) + "\": 77777", '"' + nestedPath(20) + "\": 20",
                                          '"' + nestedPath(120) + "\": 120", '"' + LONG_NAME + ".q\": 1", '"' + NAME_OF_MANY + "\": 88888", '"' + NAME_OF_MANY + '.' + (ELEMENTS_WITH_LONG_PATHS - 1) + "\": 88888", "\"z\": 93" })
        {
            String path = value.substring(0, value.indexOf(':'));
            filters.add('{' + value + '}');
            filters.add('{' + path + ": {\"$ne\": " + value.substring(value.indexOf(':') + 1) + "}}");
            filters.add('{' + path + ": {\"$exists\": true}}");
            filters.add('{' + path + ": {\"$exists\": false}}");
        }
        filters.add("{\"list\": {\"$size\": 1100}}");
        filters.add("{\"list\": {\"$elemMatch\": {\"$gt\": 70000}}}");
        filters.add("{\"$not\": {\"list\": {\"$elemMatch\": {\"$gt\": 70000}}}}");
        filters.add("{\"list\": {\"$size\": " + ELEMENTS + "}}");

        List<Query> queries = new ArrayList<>();
        for (String filter : filters)
        {
            if (filter != null)
                queries.add(new Query(filter, null, 0));
            for (String path : new String[]{ "n", "z", nestedPath(120) })
            {
                queries.add(new Query(filter, new SortOrder(path, false), 0));
                queries.add(new Query(filter, new SortOrder(path, true), 0));
            }
        }
        return queries;
    }
}
