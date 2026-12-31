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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.function.Supplier;

import org.apache.cassandra.index.json.JsonTableModel.Query;
import org.apache.cassandra.index.json.JsonTableModel.Write;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.query.SortOrder;

/**
 * Random writes to a table of {@link JsonTableModel#COLUMNS} and random queries on it. The keys and the values are few, so
 * that rows are overwritten and values are equal. Every write has a timestamp of its own, and some are older than writes
 * before them.
 */
public final class RandomJsonTable
{
    private static final String[] WORDS = { "ant", "bee", "cat", "dog", "elk" };
    private static final String[] STATUSES = { "new", "paid", "done" };
    private static final long DAY = 86_400_000L;
    /** Of the members of {@link #object}. Some need escapes, or look like a position in an array. */
    private static final String[] NAMES = { "a", "b", "c.d", "&e", "0", "1" };
    private static final String[] SORT_PATHS = { "price", "created", "name.first", "ref" };
    private static final String[] TEXT_PATHS = { "status", "name", "name.first", "name.last", "tags", "price", "address.a", "address.c&.d", "items", "items.0" };
    private static final String[] PATTERNS = { "a%", "%t", "%e%", "_e%", "b_e", "ant", "%a_", "d%g", "%o%e", "%l%", "long%", "%long1", "%longlong_", "long%1", "%0" };
    private static final String[] EXPRESSIONS = { "a.*", ".*t", ".*(e|o).*", "(bee|cat)", ".*", "", "(ant)?", ".*nglong[01].*", "(long)+1", ".*ew", "[^a-m]+" };
    private static final String[] MISTYPED = { "atn", "bea", "cot", "dgo", "neew", "piad", "dnoe" };
    /** Longer than what an index has of a string. */
    private static final String LONG_TEXT = String.join("", Collections.nCopies(40, "long"));
    /** Equal to nothing, and refused in a query. */
    private static final String EQUAL_TO_NOTHING = "{\"$binary\": \"AAAA\"}";
    private static final int MAX_CONTAINERS = 60;

    private final Random random;
    private final int keys;
    /** Each a multiple of 1,000, but for the late ones. */
    private long lastTimestamp = 1_000_000;
    private final Set<Long> lateTimestamps = new HashSet<>();
    /** Objects and arrays of the last documents. */
    private final List<Container> containers = new ArrayList<>();

    private static final class Container
    {
        private final String path;
        /** A map of the members, a list of the elements, or the text of a scalar, and so on for these. */
        private final Object value;

        private Container(String path, Object value)
        {
            this.path = path;
            this.value = value;
        }
    }

    public RandomJsonTable(Random random, int keys)
    {
        this.random = random;
        this.keys = keys;
    }

    public Write write()
    {
        String id = "k" + random.nextInt(keys);
        lastTimestamp += 1_000;
        long timestamp = lastTimestamp;
        if (random.nextInt(10) == 0)
        {
            do
            {
                timestamp = lastTimestamp - random.nextInt(50_000);
            }
            while (timestamp % 1_000 == 0 || !lateTimestamps.add(timestamp));
        }
        int kind = random.nextInt(100);
        if (kind < 45)
            return Write.insert(id, random.nextInt(20) == 0 ? null : document(), random.nextInt(4) == 0 ? null : word(), timestamp);
        if (kind < 70)
            return Write.updateDoc(id, document(), timestamp);
        if (kind < 82)
            return Write.updateNote(id, word(), timestamp);
        return kind < 92 ? Write.deleteRow(id, timestamp) : Write.deleteDoc(id, timestamp);
    }

    /** @return a write whose document is gone after so many seconds */
    public Write expiringWrite(int ttl)
    {
        lastTimestamp += 1_000;
        return Write.expiringDoc("k" + random.nextInt(keys), document(), lastTimestamp, ttl);
    }

    public String document()
    {
        List<String> members = new ArrayList<>();
        add(members, 9, "price", this::price);
        add(members, 8, "ref", () -> ReferenceExample.VALUES.get(random.nextInt(ReferenceExample.VALUES.size())));
        add(members, 9, "created", () -> random.nextInt(12) == 0 ? "null" : date());
        add(members, 9, "status", () -> quote(STATUSES[random.nextInt(STATUSES.length)]));
        add(members, 9, "name", () -> random.nextInt(8) == 0 ? quote(word())
                                                             : "{\"first\": " + quote(word()) + ", \"last\": " + quote(word()) + '}');
        add(members, 5, "tags", this::tags);
        add(members, 5, "stock", this::stock);
        add(members, 5, "open", () -> Boolean.toString(random.nextBoolean()));
        add(members, 6, "address", () -> text(remember("address", almostAsBefore("address", object(2)))));
        add(members, 4, "items", () -> text(remember("items", almostAsBefore("items", array(3)))));
        add(members, 4, "place", () -> random.nextInt(4) == 0 ? "[" + place() + ", " + place() + ']' : place());
        add(members, 7, "lines", this::lines);
        // paths that come and go
        add(members, 3, "x" + random.nextInt(20), this::price);
        return '{' + String.join(", ", members) + '}';
    }

    /**
     * Objects with the same members in many documents, some without one of them.
     */
    private String lines()
    {
        List<String> lines = new ArrayList<>();
        for (int i = random.nextInt(4); i > 0; i--)
        {
            List<String> members = new ArrayList<>();
            add(members, 8, "a", () -> random.nextInt(5) == 0 ? tags() : quote(word()));
            add(members, 5, "b", () -> random.nextInt(4) == 0 ? "null" : number());
            lines.add('{' + String.join(", ", members) + '}');
        }
        return '[' + String.join(", ", lines) + ']';
    }

    private Map<String, Object> object(int depth)
    {
        Map<String, Object> members = new LinkedHashMap<>();
        for (int i = random.nextInt(4); i > 0; i--)
            members.put(NAMES[random.nextInt(NAMES.length)], value(depth - 1));
        return members;
    }

    private List<Object> array(int depth)
    {
        List<Object> elements = new ArrayList<>();
        for (int i = random.nextInt(4); i > 0; i--)
            elements.add(value(depth - 1));
        return elements;
    }

    private Object value(int depth)
    {
        int kind = random.nextInt(depth == 0 ? 21 : 33);
        if (kind < 6)
            return number();
        if (kind < 11)
            return quote(word());
        if (kind < 13)
            return Boolean.toString(random.nextBoolean());
        if (kind < 15)
            return "null";
        if (kind < 17)
            return date();
        if (kind < 19)
            return stock();
        if (kind == 19)
            return quote(LONG_TEXT + random.nextInt(2));
        if (kind == 20)
            return EQUAL_TO_NOTHING;
        return kind < 28 ? object(depth) : array(depth);
    }

    private static String text(Object value)
    {
        List<String> parts = new ArrayList<>();
        if (value instanceof Map)
        {
            ((Map<?, ?>) value).forEach((name, member) -> parts.add(quote((String) name) + ": " + text(member)));
            return '{' + String.join(", ", parts) + '}';
        }
        if (value instanceof List)
        {
            ((List<?>) value).forEach(element -> parts.add(text(element)));
            return '[' + String.join(", ", parts) + ']';
        }
        return (String) value;
    }

    /**
     * @return sometimes one of the last documents' value at the path with a change, so that values differ in one place or
     * in their order only, otherwise the other value
     */
    private Object almostAsBefore(String path, Object other)
    {
        Container container = containers.isEmpty() ? null : containers.get(random.nextInt(containers.size()));
        return container != null && container.path.equals(path) ? changed(container.value, true) : other;
    }

    private Object remember(String path, Object value)
    {
        if (value instanceof String)
            return value;
        if (containers.size() == MAX_CONTAINERS)
            containers.remove(0);
        containers.add(new Container(path, value));
        if (value instanceof Map)
            ((Map<?, ?>) value).forEach((name, member) -> remember(path + '.' + EscapedPaths.escape((String) name), member));
        for (int i = 0; value instanceof List && i < ((List<?>) value).size(); i++)
            remember(path + '.' + i, ((List<?>) value).get(i));
        return value;
    }

    /**
     * @return the value with changes, and without what a query refuses
     */
    private Object changed(Object value, boolean isChanged)
    {
        List<Object> values = value instanceof Map ? new ArrayList<>(((Map<?, ?>) value).values())
                                                   : value instanceof List ? new ArrayList<>((List<?>) value) : null;
        if (values == null)
            return isChanged ? changed(value(1), false) : value.equals(EQUAL_TO_NOTHING) ? "0" : value;
        int change = isChanged ? random.nextInt(9) : -1;
        // most often one of the members, or something in it
        int member = change >= 4 && !values.isEmpty() ? random.nextInt(values.size()) : -1;
        for (int i = 0; i < values.size(); i++)
            values.set(i, changed(values.get(i), i == member));
        List<Object> names = value instanceof Map ? new ArrayList<>(((Map<?, ?>) value).keySet()) : null;
        if (change == 0 || change == 1)
        {
            Collections.reverse(values);
            if (names != null)
                Collections.reverse(names);
        }
        else if (change == 2)
        {
            values.clear();
        }
        else if (change == 3 && !values.isEmpty())
        {
            values.remove(values.size() - 1);
        }
        if (names == null)
            return values;
        Map<Object, Object> members = new LinkedHashMap<>();
        for (int i = 0; i < values.size(); i++)
            members.put(names.get(i), values.get(i));
        return members;
    }

    /**
     * On an object or an array of one of the last documents.
     */
    private String containerCondition()
    {
        if (containers.isEmpty())
            return "\"address\": {}";
        Container container = containers.get(random.nextInt(containers.size()));
        String literal = text(changed(container.value, random.nextBoolean()));
        String other = random.nextInt(3) == 0 ? number() : text(changed(container.value, true));
        String condition;
        switch (random.nextInt(10))
        {
            case 0:
            case 1:
                condition = "{\"$ne\": " + literal + '}';
                break;
            case 2:
            case 3:
                condition = "{\"$in\": [" + other + ", " + literal + "]}";
                break;
            case 4:
            case 5:
                condition = "{\"$nin\": [" + literal + ", " + other + "]}";
                break;
            case 6:
                condition = "{\"$all\": [" + (container.value instanceof List && !((List<?>) container.value).isEmpty()
                                               ? text(changed(((List<?>) container.value).get(0), false)) : literal) + "]}";
                break;
            default:
                condition = literal;
        }
        return quote(container.path) + ": " + condition;
    }

    /**
     * @return a condition on one of the last documents' arrays that has one of its elements, sometimes with a change
     */
    public String elementCondition()
    {
        List<Container> arrays = new ArrayList<>();
        for (Container container : containers)
        {
            if (container.value instanceof List && !((List<?>) container.value).isEmpty())
                arrays.add(container);
        }
        if (arrays.isEmpty())
            return "{\"items\": []}";
        Container array = arrays.get(random.nextInt(arrays.size()));
        List<?> elements = (List<?>) array.value;
        String literal = text(changed(elements.get(random.nextInt(elements.size())), random.nextInt(4) == 0));
        // some of the digits as positions only
        String path = random.nextBoolean() ? array.path : array.path.replaceAll("\\.([0-9])(?=\\.|$)", ".&$1");
        return '{' + quote(path) + ": " + (random.nextBoolean() ? "{\"$elemMatch\": {\"$eq\": " + literal + "}}" : text(changed(array.value, false))) + '}';
    }

    /**
     * On one of the {@link #lines}.
     */
    private String lineCondition()
    {
        String line = "lines." + anyOf("0", "1", "2", "&0", "&1", "&2");
        switch (random.nextInt(4))
        {
            case 0:
                return quote(line + ".b") + ": " + comparison(this::number);
            case 1:
                return quote(line + ".a") + ": " + pattern();
            case 2:
                return quote(line + anyOf("", ".a", ".b")) + ": {\"" + anyOf("$exists", "$null", "$hasValue") + "\": " + random.nextBoolean() + '}';
            default:
                return quote(line + ".a") + ": " + comparison(() -> quote(word()));
        }
    }

    private String eachOperand()
    {
        switch (random.nextInt(5))
        {
            case 0:
                return pattern();
            case 1:
                return "{\"" + anyOf("$exists", "$null", "$hasValue") + "\": " + random.nextBoolean() + '}';
            case 2:
                return comparison(() -> quote(word()));
            default:
                return comparison(this::number);
        }
    }

    /**
     * For one of the {@link #lines}, or another object.
     */
    private String elementFilter(int depth)
    {
        switch (depth == 0 ? 9 : random.nextInt(10))
        {
            case 0:
                return "{\"$not\": " + elementFilter(depth - 1) + '}';
            case 1:
                return "{\"$or\": [" + elementFilter(depth - 1) + ", " + elementFilter(depth - 1) + "]}";
            case 2:
            case 3:
                return "{\"$and\": [" + elementFilter(depth - 1) + ", " + elementFilter(depth - 1) + "]}";
            case 4:
                return "{\"" + anyOf("a", "b") + "\": {\"$elemMatch\": " + (random.nextBoolean() ? elementItself() : elementFilter(0)) + "}}";
            default:
                switch (random.nextInt(5))
                {
                    case 0:
                        return "{\"a\": " + pattern() + '}';
                    case 1:
                        return "{\"" + anyOf("a", "b", "a.&0", "a.&1") + "\": {\"" + anyOf("$exists", "$null", "$hasValue") + "\": " + random.nextBoolean() + "}}";
                    case 2:
                        return "{\"" + anyOf("a", "a.&0", "a.&1") + "\": " + comparison(() -> quote(word())) + '}';
                    default:
                        return "{\"" + anyOf("b", "b", "b", "a.&+.b") + "\": " + comparison(this::number) + '}';
                }
        }
    }

    /**
     * On the elements of an array themselves.
     */
    private String elementItself()
    {
        String condition = "{\"\": " + (random.nextInt(4) == 0 ? pattern() : comparison(random.nextBoolean() ? this::number : () -> quote(word()))) + '}';
        return random.nextInt(4) != 0 ? condition : "{\"" + anyOf("$or", "$and") + "\": [" + condition + ", {\"\": {\"" + anyOf("$null", "$hasValue") + "\": " + random.nextBoolean() + "}}]}";
    }

    private void add(List<String> members, int ofTen, String name, Supplier<String> value)
    {
        if (random.nextInt(10) < ofTen)
            members.add(quote(name) + ": " + value.get());
    }

    private String price()
    {
        int kind = random.nextInt(20);
        return kind == 0 ? "null" : kind == 1 ? quote(word()) : kind == 2 ? tags() : kind == 3 ? "{}" : number();
    }

    private String number()
    {
        return random.nextInt(3) == 0 ? (random.nextInt(20) - 5) + ".5" : Integer.toString(random.nextInt(20) - 5);
    }

    /** On a grid, in one of the forms of a point, or something else. */
    private String place()
    {
        int longitude = 176 + random.nextInt(9);
        String point = "\"lat\": " + random.nextInt(5) + ", \"lon\": " + (longitude > 180 ? longitude - 360 : longitude);
        switch (random.nextInt(8))
        {
            case 0:
                return "{\"lat\": " + (random.nextBoolean() ? "95" : quote("1")) + ", \"lon\": 178}";
            case 1:
                return "{\"type\": \"Point\", " + point + '}';
            case 2:
                return number();
            case 3:
            case 4:
            case 5:
                return "{\"type\": \"Point\", \"coordinates\": [" + point.replaceAll(".*: (.*), .*: (.*)", "$2, $1") + "]}";
            default:
                return '{' + point + '}';
        }
    }

    private String geoWithin()
    {
        String center = "{\"lat\": " + random.nextInt(5) + ", \"lon\": " + (random.nextBoolean() ? 176 + random.nextInt(5) : -180 + random.nextInt(4)) + '}';
        switch (random.nextInt(3))
        {
            case 0:
                return "{\"circle\": {\"center\": " + center + ", \"radius\": " + random.nextInt(400) * 1000 + "}}";
            case 1:
                return "{\"box\": {\"southwest\": {\"lat\": 1, \"lon\": " + (176 + random.nextInt(5)) + "}, \"northeast\": {\"lat\": " + (1 + random.nextInt(4)) + ", \"lon\": " + (random.nextBoolean() ? "180" : "-178") + "}}}";
            default:
                return "{\"polygon\": {\"type\": \"Polygon\", \"coordinates\": [[[176, 0], [180, 0], [" + (177 + random.nextInt(4)) + ", 4], [176, 0]]]}}";
        }
    }

    /** Some that a double can't tell apart. */
    private String stock()
    {
        return Long.toString((1L << 53) + random.nextInt(4));
    }

    private String date()
    {
        return "{\"$date\": " + (1_700_000_000_000L + DAY * random.nextInt(10)) + '}';
    }

    private String tags()
    {
        List<String> tags = new ArrayList<>();
        for (int i = random.nextInt(4); i > 0; i--)
            tags.add(quote(word()));
        return '[' + String.join(", ", tags) + ']';
    }

    private String word()
    {
        return WORDS[random.nextInt(WORDS.length)];
    }

    private static String quote(String text)
    {
        return '"' + text + '"';
    }

    public static Write withSeveralFields(Random random, int i)
    {
        String[] values = { "null", "true", "[]", "{}", "1", "0", "-1", "\"a\"", "\"a\\u0000\"", "\"ab\"",
                            "9007199254740992", "9007199254740993", quote(LONG_TEXT + random.nextInt(10)) };
        String doc = "{\"group\": " + random.nextInt(3) + ", \"number\": " + random.nextInt(10000) +
                     (random.nextInt(4) == 0 ? "" : ", \"value\": " + values[random.nextInt(values.length)]) + "}";
        return Write.insert("k" + i, doc, null, 1000 + i);
    }

    public static Query severalFields(Random random)
    {
        List<String> paths = new ArrayList<>(List.of("value", "group", "number"));
        Collections.shuffle(paths, random);
        List<String> sort = new ArrayList<>();
        for (String path : paths)
        {
            if (path.equals("value") && random.nextBoolean())
                sort.add(withMissing(path, random));
            else
                sort.add(quote(path) + (random.nextBoolean() ? ": 1" : ": -1"));
        }
        return new Query(null, JsonTableModel.byFields(String.join(", ", sort)), 0);
    }

    private static String withMissing(String path, Random random)
    {
        return quote(path) + ": {\"order\": \"" + (random.nextBoolean() ? "asc" : "desc") +
               "\", \"missing\": \"" + (random.nextBoolean() ? "_first" : "_last") + "\"}";
    }

    public Query query()
    {
        if (random.nextInt(8) == 0)
        {
            ReferenceExample example = ReferenceExample.CONDITIONS.get(random.nextInt(ReferenceExample.CONDITIONS.size()));
            SortOrder sort = random.nextBoolean() ? new SortOrder("ref", random.nextBoolean()) : null;
            return new Query(example.filter("ref"), sort, random.nextInt(10));
        }
        String filter = random.nextInt(5) == 0 ? null : filter(random.nextInt(3));
        // with a single key the rows are told apart by their clusterings, and a filter can't name them
        if (keys > 1 && random.nextInt(6) == 0)
            filter = filter == null ? named() : "{\"$and\": [" + filter + ", " + named() + "]}";
        SortOrder sort = random.nextInt(3) == 0 ? null : sort();
        return new Query(filter, sort, random.nextInt(3) == 0 ? 1 + random.nextInt(30) : 0);
    }

    private SortOrder sort()
    {
        if (random.nextInt(4) != 0)
            return new SortOrder(SORT_PATHS[random.nextInt(SORT_PATHS.length)], random.nextBoolean());

        List<String> paths = new ArrayList<>(List.of(SORT_PATHS));
        Collections.shuffle(paths, random);
        List<String> fields = new ArrayList<>();
        for (int i = 2 + random.nextInt(2); i > 0; i--)
        {
            String path = paths.get(i - 1);
            fields.add(random.nextBoolean() ? withMissing(path, random) : quote(path) + (random.nextBoolean() ? ": 1" : ": -1"));
        }
        return JsonTableModel.byFields(String.join(", ", fields));
    }

    /**
     * @return a filter for some rows by their keys, of which some don't exist
     */
    private String named()
    {
        List<String> ids = new ArrayList<>();
        for (int i = 1 + random.nextInt(20); i > 0; i--)
            ids.add(quote("k" + random.nextInt(keys + 3)));
        return "{\"_id\": {\"$in\": [" + String.join(", ", ids) + "]}}";
    }

    public String filter()
    {
        return filter(random.nextInt(3));
    }

    private String filter(int depth)
    {
        if (depth == 0 || random.nextInt(4) == 0)
            return '{' + condition() + '}';
        switch (random.nextInt(4))
        {
            case 0:
                return "{\"$not\": " + filter(depth - 1) + '}';
            case 1:
                return "{\"$or\": [" + filter(depth - 1) + ", " + filter(depth - 1) + "]}";
            default:
                return "{\"$and\": [" + filter(depth - 1) + ", " + filter(depth - 1) + "]}";
        }
    }

    private String pattern()
    {
        // without a wildcard
        if (random.nextInt(5) == 0)
            return "{\"" + anyOf("$like", "$regexp") + "\": " + quote(word()) + '}';
        int pattern = random.nextInt(PATTERNS.length + EXPRESSIONS.length);
        return pattern < PATTERNS.length ? "{\"$like\": " + quote(PATTERNS[pattern]) + '}' : "{\"$regexp\": " + quote(EXPRESSIONS[pattern - PATTERNS.length]) + '}';
    }

    private String condition()
    {
        switch (random.nextInt(24))
        {
            case 14:
                return quote(anyOf("place", "place", "place.0", "place.1", "place.&1")) + ": {\"$geoWithin\": " + geoWithin() + '}';
            case 16:
            case 17:
                return lineCondition();
            case 18:
            case 19:
                return "\"lines\": {\"$elemMatch\": " + elementFilter(2) + '}';
            // through an object or an array of objects
            case 21:
                return quote(anyOf("lines", "address", "items", "price") + ".&+." + anyOf("a", "b", "a.&+.b", "b.&+.a")) + ": " + eachOperand();
            case 22:
                return quote(anyOf("lines.&+", "lines.&+", "address.&+", "items.&+", "address.&+.a.&+", "items.&+.a.&+")) + ": {\"$elemMatch\": " + elementFilter(2) + '}';
            case 23:
                return quote(anyOf("name", "ref", "lines") + ".&+." + anyOf("first", "a", "b")) + ": " + eachOperand();
            case 20:
                return quote(anyOf("tags", "price", "items", "items.0", "items.&1", "address.a")) + ": {\"$elemMatch\": " + (random.nextBoolean() ? elementItself() : elementFilter(1)) + '}';
            case 11:
                return "\"" + textPath() + "\": " + pattern();
            case 12:
                return "\"$not\": {\"" + textPath() + "\": " + pattern() + '}';
            case 13:
                String fuzzy = "\"" + textPath() + "\": {\"$fuzzy\": " + quote(MISTYPED[random.nextInt(MISTYPED.length)]) + '}';
                return random.nextBoolean() ? "\"$not\": {" + fuzzy + '}' : fuzzy;
            case 0:
                return "\"status\": " + quote(STATUSES[random.nextInt(STATUSES.length)]);
            case 1:
                return "\"price\": " + comparison(this::number);
            case 2:
                return "\"created\": " + comparison(this::date);
            case 3:
                return "\"name.first\": " + comparison(() -> quote(word()));
            case 4:
                return "\"tags\": " + (random.nextBoolean() ? quote(word())
                                                            : random.nextBoolean() ? "{\"$size\": " + (random.nextBoolean() ? "" + random.nextInt(4) : "{\"$gte\": " + random.nextInt(3) + ", \"$lt\": " + (2 + random.nextInt(3)) + '}') + '}'
                                                                                   : "{\"$all\": [" + quote(word()) + ", " + quote(word()) + "]}");
            case 15:
                if (random.nextInt(3) == 0)
                    return "\"tags\": {\"$elemMatch\": {\"$in\": [" + quote(word()) + ", " + quote(word()) + "]}}";
                return "\"tags\": {\"$elemMatch\": {\"$gte\": " + quote(word()) + (random.nextBoolean() ? "" : ", \"$lte\": " + quote(word())) + "}}";
            case 5:
                return "\"stock\": " + comparison(this::stock);
            case 6:
                return '"' + (random.nextBoolean() ? "x" + random.nextInt(20) : anyOf("price", "tags", "name", "stock")) + "\": {\"" + anyOf("$exists", "$null", "$hasValue") + "\": " + random.nextBoolean() + '}';
            case 7:
            case 8:
            case 9:
                return containerCondition();
            default:
                return random.nextBoolean() ? "\"price\": null" : "\"open\": {\"$ne\": " + random.nextBoolean() + '}';
        }
    }

    private String anyOf(String... values)
    {
        return values[random.nextInt(values.length)];
    }

    private String textPath()
    {
        return TEXT_PATHS[random.nextInt(TEXT_PATHS.length)];
    }

    private String comparison(Supplier<String> value)
    {
        switch (random.nextInt(6))
        {
            case 0:
                return value.get();
            case 1:
                return "{\"$ne\": " + value.get() + '}';
            case 2:
                return "{\"$in\": [" + value.get() + ", " + value.get() + "]}";
            case 3:
                return "{\"$gte\": " + value.get() + ", \"$lt\": " + value.get() + '}';
            case 4:
                return "{\"$gt\": " + value.get() + '}';
            default:
                return "{\"$lte\": " + value.get() + '}';
        }
    }
}
