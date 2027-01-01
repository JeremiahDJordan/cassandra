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
import java.util.Deque;
import java.util.List;
import java.util.function.BiConsumer;
import javax.annotation.Nullable;

import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.InvalidJsonException;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.BooleanValue;
import org.apache.cassandra.index.json.model.JsonValue.ContainerValue;
import org.apache.cassandra.index.json.model.JsonValue.DateValue;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectIdValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.model.JsonValue.TypedValue;
import org.apache.cassandra.index.json.model.ValuePath;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.JsonUtils;

/**
 * Writes the expression that {@link QueryExpressionParser} reads, for searches that are written in another language. Conditions, values and paths are given and
 * returned as parts of its text. The same search always has the same text, as a paging state depends on it.
 */
public final class SearchWriter
{
    private SearchWriter()
    {
    }

    /**
     * @param names of the members and places on the way, without escapes
     * @throws InvalidRequestException if no document can be searched by one of the names
     */
    public static String path(List<String> names)
    {
        for (String name : names)
        {
            if (name.isEmpty())
                throw new InvalidRequestException("A member with an empty name can't be searched");
            if (name.startsWith("$"))
                throw new InvalidRequestException("A member whose name begins with $ can't be searched: " + EscapedPaths.quote(name));
        }
        return EscapedPaths.join(names);
    }

    /**
     * @param paths to look for words at
     * @throws InvalidRequestException if the text of the list would be another one
     */
    public static String textPaths(List<String> paths)
    {
        for (String path : paths)
        {
            if (path.indexOf(',') >= 0 || !path.trim().equals(path))
                throw new InvalidRequestException("Words can't be searched at a path with a comma or with a space at its end: " + EscapedPaths.quote(path));
        }
        return String.join(",", paths);
    }

    public static String string(String text)
    {
        return JsonUtils.writeAsJsonString(text);
    }

    public static String list(List<String> values)
    {
        return '[' + String.join(",", values) + ']';
    }

    /**
     * @param members names and values in turn. A member whose value is {@code null} is left out
     */
    public static String object(String... members)
    {
        StringBuilder object = new StringBuilder("{");
        for (int i = 0; i < members.length; i += 2)
        {
            if (members[i + 1] == null)
                continue;
            if (object.length() > 1)
                object.append(',');
            object.append(string(members[i])).append(':').append(members[i + 1]);
        }
        return object.append('}').toString();
    }

    public static String value(JsonValue value)
    {
        return value(value, null);
    }

    /** A literal can have as many levels as a document, too many for recursion. */
    static String value(JsonValue value, @Nullable BiConsumer<ValuePath, JsonValue> check)
    {
        ValuePath path = ValuePath.ROOT;
        if (check != null)
            check.accept(path, value);
        if (!value.isContainer())
            return scalar(value);

        StringBuilder text = new StringBuilder();
        Deque<ContainerValue> parents = new ArrayDeque<>();
        Deque<Integer> positions = new ArrayDeque<>();
        ContainerValue container = (ContainerValue) value;
        int i = 0;
        while (true)
        {
            boolean object = container instanceof ObjectValue;
            if (i == 0)
                text.append(object ? '{' : '[');
            if (i == container.size())
            {
                text.append(object ? '}' : ']');
                if (parents.isEmpty())
                    return text.toString();
                container = parents.pop();
                i = positions.pop();
                path = path.parent();
                continue;
            }
            if (i > 0)
                text.append(',');
            ValuePath child;
            if (object)
            {
                String name = ((ObjectValue) container).name(i);
                text.append(string(name)).append(':');
                child = path.member(name);
            }
            else
                child = path.element(i);
            JsonValue next = container.value(i++);
            if (check != null)
                check.accept(child, next);
            if (!next.isContainer())
                text.append(scalar(next));
            else
            {
                parents.push(container);
                positions.push(i);
                path = child;
                container = (ContainerValue) next;
                i = 0;
            }
        }
    }

    private static String scalar(JsonValue value)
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
                return object("$date", Long.toString(((DateValue) value).millis()));
            case UUID:
                return object("$uuid", string(((TypedValue) value).text()));
            case BINARY:
                return object("$binary", string(((TextValue) value).text()));
            case OBJECT_ID:
                return object("$objectId", string(Hex.bytesToHex(((ObjectIdValue) value).bytes())));
            default:
                throw new IllegalArgumentException("Not a value of a document: " + value.kind());
        }
    }

    /**
     * @param operator of the expression, with its $
     */
    public static String condition(String path, String operator, String operand)
    {
        return object(path, object(operator, operand));
    }

    public static String and(List<String> conditions)
    {
        return group("$and", conditions);
    }

    public static String or(List<String> conditions)
    {
        return group("$or", conditions);
    }

    private static String group(String operator, List<String> conditions)
    {
        return conditions.size() == 1 ? conditions.get(0) : object(operator, list(conditions));
    }

    public static String not(String condition)
    {
        return object("$not", condition);
    }

    /**
     * Finds missing paths too.
     */
    public static String isNull(String path)
    {
        return or(List.of(condition(path, "$exists", "false"), condition(path, "$null", "true")));
    }

    public static String isNotNull(String path)
    {
        return object(path, object("$exists", "true", "$null", "false"));
    }

    /**
     * @param isLast whether the documents without a value come last, in either direction
     */
    public static String order(boolean isDescending, boolean isLast)
    {
        return object("order", isDescending ? "\"desc\"" : "\"asc\"", "missing", isLast ? "\"_last\"" : "\"_first\"");
    }

    /**
     * @param expression a valid one with an order by a score
     * @return one that finds the same documents by a filter. It takes all words for typing errors and starts of words, and not only the best ones
     */
    public static ByteBuffer withoutRank(ByteBuffer expression, int maxNumberLength)
    {
        ObjectValue root;
        try
        {
            root = DocumentParser.parseExpression(expression, maxNumberLength).root();
        }
        catch (InvalidJsonException e)
        {
            throw new IllegalArgumentException("Not a valid expression", e);
        }
        List<String> conditions = new ArrayList<>(2);
        if (root.get("filter") != null)
            conditions.add(value(root.get("filter")));
        ObjectValue sort = (ObjectValue) root.get("sort");
        // the short form has the text at its path
        conditions.add(sort.get("$search") == null ? condition(sort.name(0), "$match", object("query", value(sort.value(0)), "matchCriteria", "\"any\""))
                                                   : words((ObjectValue) sort.get("$search")));
        return expression(and(conditions), null);
    }

    private static String words(ObjectValue search)
    {
        List<String> paths = new ArrayList<>();
        JsonValue path = search.get("path");
        if (path.kind() == JsonValue.Kind.STRING)
            paths.add(((TextValue) path).text());
        for (int i = 0; path.isContainer() && i < path.size(); i++)
            paths.add(path.kind() == JsonValue.Kind.OBJECT ? ((ObjectValue) path).name(i) : ((TextValue) ((ArrayValue) path).element(i)).text());

        if (search.get("phrase") != null)
            return condition(textPaths(paths), "$phrase", object("query", member(search, "phrase"), "slop", member(search, "slop")));
        if (search.get("word") != null)
            return condition(textPaths(paths), "$match", object("word", value(search.get("word"))));

        String minimum = member(search, "minimumShouldMatch");
        String criteria = member(search, "matchCriteria");
        if (minimum == null && criteria == null)
            criteria = "\"any\"";
        String type = member(search, "type");
        // one of the paths has the words that are needed by itself
        boolean isPerPath = paths.size() > 1 && ("\"best_fields\"".equals(type) || "\"most_fields\"".equals(type));
        String words = object("query", member(search, "query"),
                              "matchCriteria", criteria,
                              "minimumShouldMatch", minimum,
                              "fuzzy", member(search, "fuzzy"),
                              "prefix", member(search, "prefix"),
                              "type", isPerPath ? "\"best_fields\"" : null);
        return condition(textPaths(paths), "$match", words);
    }

    @Nullable
    private static String member(ObjectValue object, String name)
    {
        JsonValue member = object.get(name);
        return member == null ? null : value(member);
    }

    /**
     * @param filter {@code null} for all documents
     * @param sort {@code null} for no order
     */
    public static ByteBuffer expression(@Nullable String filter, @Nullable String sort)
    {
        return expression(filter, sort, false);
    }

    /**
     * @param tracksTotal whether the number of all matches is wanted with the first page
     */
    public static ByteBuffer expression(@Nullable String filter, @Nullable String sort, boolean tracksTotal)
    {
        return ByteBufferUtil.bytes(object("filter", filter, "sort", sort, QueryExpressionParser.TRACK_TOTAL_HITS, tracksTotal ? "true" : null));
    }
}
