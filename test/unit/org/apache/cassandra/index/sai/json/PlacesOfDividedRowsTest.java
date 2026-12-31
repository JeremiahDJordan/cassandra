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
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Sorts of few rows in many parts, with write times in no relation to the order of the writes, and many deletions.
 */
public class PlacesOfDividedRowsTest extends JsonIndexTester
{
    private static final String[] PATHS = { "a", "b", "tags.0", "nums.0", "attr.x", "title" };
    private Random random;

    @BeforeClass
    public static void allowRows()
    {
        CassandraRelevantProperties.JSON_INDEX_ROWS.setBoolean(true);
    }

    @After
    public void restoreBatches()
    {
        RandomRowIndexTest.setBatches(false);
        DividedRows.minMatches = 4096;
        DividedRows.lookUps = DividedRows.LookUpsOfOrder.BY_PRICE;
    }

    /**
     * Rows with parts at the same or at other places in several SSTables and a memtable, in small pages. The SSTables change between two pages.
     */
    @Test
    public void testPages() throws Throwable
    {
        random = new Random(3);
        String[] orders = { "1", "-1", "{\"order\": \"asc\", \"missing\": \"_last\"}", "{\"order\": \"desc\", \"missing\": \"_first\"}" };
        for (String[] paths : new String[][]{ { "attr.x" }, { "a" }, { "nums.0" }, { "a", "attr.x" }, { "attr.x", "b" } })
        {
            for (String order : orders)
            {
                for (boolean isSmall : new boolean[]{ true, false })
                {
                    RandomRowIndexTest.setBatches(isSmall);
                    createParts();
                    String sort = Arrays.stream(paths).map(path -> '"' + path + "\": " + order).collect(Collectors.joining(", "));
                    for (int pageSize : new int[]{ 1, 2, 7, 5000 })
                        checkPages(paths, order, "{\"sort\": {" + sort + "}}", pageSize, Integer.MAX_VALUE, pageSize == 2);
                    for (int limit : new int[]{ 1, 2, 3, 40 })
                        checkPages(paths, order, "{\"sort\": {" + sort + "}}", 5000, limit, false);
                }
            }
        }
    }

    /** Each row has parts in up to four places, of which the last one is a memtable. */
    private void createParts() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int, d int, tags set<text>, nums list<int>, attr map<text, int>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        String[][] kinds = { { "c = 1", "d = 1", "attr['h'] = 1", "nums = [1]" },
                             { "a = 1, attr['x'] = 1, nums = [1, 2]", "c = 1", "d = 1", "" },
                             { "", "c = 1", "a = 2, b = 3", "attr['x'] = 3" },
                             { "a = 3, attr['x'] = 2, nums = [1, 3]", "c = 1", "a = null, attr['x'] = null, nums = nums - [3]", "d = 1" },
                             { "d = 1", "a = 1, b = 2", "a = 3, b = null", "c = 1" },
                             { "c = 1", "d = 1", "b = 1, nums = [4]", "attr = {'h': 1}" },
                             { "a = 2, b = 2, nums = [5, 5], attr = {'x': 2}", "", "", "" } };
        for (int part = 0; part < 4; part++)
        {
            flush();
            for (int id = 0; id < 20 * kinds.length; id++)
            {
                // the parts of each row in another order of the SSTables
                String set = kinds[id % kinds.length][(part + id / kinds.length) % 4];
                if (!set.isEmpty())
                    execute("UPDATE %s USING TIMESTAMP " + (10 + (part + id / kinds.length) % 4) + " SET " + set + " WHERE id = " + id);
            }
        }
    }

    /**
     * A part of a row that only deletes something, in a memtable, alone in its SSTable or beside documents, and compacted with others.
     */
    @Test
    public void testPartsThatOnlyDelete() throws Throwable
    {
        random = new Random(4);
        String[] deletions = { "DELETE a FROM %s", "DELETE attr['x'] FROM %s", "DELETE attr FROM %s", "DELETE nums[0] FROM %s", "UPDATE %s SET nums = nums - [7]", "DELETE nums FROM %s",
                               "UPDATE %s SET tags = tags - {'k'}", "DELETE tags FROM %s", "DELETE title FROM %s", "DELETE FROM %s", "DELETE a, attr, nums, tags, title FROM %s" };
        for (String deletion : deletions)
        {
            for (int others : new int[]{ 0, 300 })
            {
                for (boolean isLast : new boolean[]{ true, false })
                {
                    RandomRowIndexTest.setBatches(random.nextBoolean());
                    DividedRows.minMatches = random.nextBoolean() ? 1 : 4096;
                    DividedRows.lookUps = DividedRows.LookUpsOfOrder.values()[random.nextInt(3)];
                    createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int, title text, body text, tags set<text>, nums list<int>, attr map<text, int>)");
                    disableCompaction();
                    index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, body, tags'}");
                    for (int id = 0; id < 6; id++)
                        execute("UPDATE %s SET a = ?, title = 'red', nums = [7, 8], tags = {'k', 'm'}, attr = {'x': 5, 'y': 6} WHERE id = ?", id % 3, id);
                    flush();
                    // which can be the only thing that is left of the row
                    if (!isLast)
                        execute("UPDATE %s SET c = 1 WHERE id = 1");
                    flush();
                    for (int id = 1; id < 3; id++)
                        execute(deletion + " WHERE id = " + id);
                    for (int id = 1000; id < 1000 + others; id++)
                        execute("UPDATE %s SET a = 9, attr['x'] = 9 WHERE id = ?", id);
                    for (String place : new String[]{ "memtable", "SSTable", "compacted with the part before", "compacted" })
                    {
                        if (place.startsWith("SSTable"))
                            flush();
                        else if (place.endsWith("before"))
                            compactSome();
                        else if (place.equals("compacted"))
                            compact();
                        checkAll(deletion + ", " + others + " others, " + isLast + ", " + place);
                    }
                }
            }
        }
    }

    private void checkAll(String message) throws Throwable
    {
        Map<Integer, Map<String, Object>> rows = rows();
        Map<String, Predicate<Map<String, Object>>> filters = new LinkedHashMap<>();
        filters.put("{\"a\": 1}", row -> Integer.valueOf(1).equals(row.get("a")));
        filters.put("{\"a\": {\"$ne\": 1}}", row -> !Integer.valueOf(1).equals(row.get("a")));
        for (String path : new String[]{ "a", "attr.x", "nums.0", "tags", "title" })
        {
            filters.put("{\"" + path + "\": {\"$exists\": true}}", row -> row.containsKey(path));
            filters.put("{\"" + path + "\": {\"$exists\": false}}", row -> !row.containsKey(path));
        }
        filters.put("{\"attr.x\": {\"$gte\": 5}}", row -> row.containsKey("attr.x"));
        filters.put("{\"nums\": 7}", row -> row.containsKey("nums") && ((Collection<?>) row.get("nums")).contains(7));
        filters.put("{\"nums\": {\"$size\": 1}}", row -> row.containsKey("nums") && ((Collection<?>) row.get("nums")).size() == 1);
        filters.put("{\"nums.0\": 8}", row -> Integer.valueOf(8).equals(row.get("nums.0")));
        filters.put("{\"tags\": {\"$nin\": [\"k\"]}}", row -> !row.containsKey("tags") || !((Collection<?>) row.get("tags")).contains("k"));
        filters.put("{\"title\": {\"$match\": \"red\"}}", row -> row.containsKey("title"));
        filters.put("{\"$or\": [{\"a\": 1}, {\"attr.x\": {\"$exists\": false}}]}", row -> Integer.valueOf(1).equals(row.get("a")) || !row.containsKey("attr.x"));
        for (Map.Entry<String, Predicate<Map<String, Object>>> filter : filters.entrySet())
        {
            List<Integer> expected = rows.keySet().stream().filter(id -> filter.getValue().test(rows.get(id))).collect(Collectors.toList());
            String search = "FROM %s WHERE expr(" + index + ", '{\"filter\": " + filter.getKey();
            assertThat(ids("SELECT id " + search + "}')")).as(message + filter).containsExactlyElementsOf(expected);
            assertThat(executeSearch("SELECT count(*) " + search + "}')").one().getLong("count")).as(message + filter + " count").isEqualTo(expected.size());
            for (String[] paths : new String[][]{ { "a" }, { "attr.x" }, { "nums.0" }, { "tags.0" }, { "a", "attr.x" } })
            {
                for (int order : new int[]{ 1, -1 })
                {
                    Comparator<Integer> all = (left, right) -> 0;
                    for (String path : paths)
                    {
                        Comparator<Object> ofValue = (left, right) -> path.equals("tags.0") ? ((String) left).compareTo((String) right) : Integer.compare((Integer) left, (Integer) right);
                        all = all.thenComparing(id -> rows.get(id).get(path), order > 0 ? Comparator.nullsFirst(ofValue) : Comparator.nullsLast(ofValue.reversed()));
                    }
                    String sort = ", \"sort\": {" + Arrays.stream(paths).map(path -> '"' + path + "\": " + order).collect(Collectors.joining(", ")) + '}';
                    assertThat(ids("SELECT id " + search + sort + "}')")).as(message + filter + sort).containsExactlyElementsOf(expected.stream().sorted(all).collect(Collectors.toList()));
                }
            }
            for (String path : new String[]{ "\"title\"", "[\"title\", \"body\"]", "\"tags\"" })
            {
                boolean isInTags = path.contains("tags");
                String ranked = ", \"sort\": {\"$search\": {\"query\": \"" + (isInTags ? "k" : "red") + "\", \"path\": " + path + "}}";
                List<Integer> withWord = expected.stream().filter(id -> isInTags ? rows.get(id).containsKey("tags") && ((Collection<?>) rows.get(id).get("tags")).contains("k") : rows.get(id).containsKey("title"))
                                                 .collect(Collectors.toList());
                assertThat(ids("SELECT id " + search + ranked + "}') LIMIT 1000")).as(message + filter + ranked).containsExactlyInAnyOrderElementsOf(withWord);
            }
        }
    }

    private List<Integer> ids(String select) throws Throwable
    {
        List<Integer> ids = new ArrayList<>();
        for (UntypedResultSet.Row row : executeSearch(select))
            ids.add(row.getInt("id"));
        return ids;
    }

    private void checkPages(String[] paths, String order, String expression, int pageSize, int limit, boolean changes) throws Throwable
    {
        Map<Integer, Map<String, Object>> rows = rows();
        boolean isDescending = order.contains("-1") || order.contains("desc");
        boolean isMissingFirst = order.contains("missing") ? order.contains("_first") : !isDescending;
        Comparator<Object> ofValue = Comparator.comparing(value -> (Integer) value);
        Comparator<Integer> all = (left, right) -> 0;
        for (String path : paths)
            all = all.thenComparing(id -> rows.get(id).get(path), isMissingFirst ? Comparator.nullsFirst(isDescending ? ofValue.reversed() : ofValue)
                                                                                 : Comparator.nullsLast(isDescending ? ofValue.reversed() : ofValue));
        List<Integer> expected = rows.keySet().stream().sorted(all).limit(limit).collect(Collectors.toList());
        List<Integer> found = new ArrayList<>();
        String select = "SELECT id FROM %s WHERE expr(" + index + ", '" + expression + "')" + (limit == Integer.MAX_VALUE ? "" : " LIMIT " + limit);
        for (UntypedResultSet.Row row : searchRows(select, pageSize))
        {
            found.add(row.getInt("id"));
            if (changes && found.size() == 20)
                flush();
            if (changes && (found.size() == 41 || found.size() == 62))
                compactSome();
        }
        assertThat(found).as(expression + ", pages of " + pageSize + ", limit " + limit + ", of " + rows).isEqualTo(expected);
    }

    @Test
    public void testPlaces() throws Throwable
    {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        for (long seed = System.nanoTime(); System.nanoTime() < end; seed++)
        {
            random = new Random(seed);
            RandomRowIndexTest.setBatches(random.nextBoolean());
            DividedRows.minMatches = random.nextBoolean() ? 1 : 4096;
            DividedRows.lookUps = DividedRows.LookUpsOfOrder.values()[random.nextInt(3)];
            List<String> steps = new ArrayList<>();
            createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, title text, body text, tags set<text>, nums list<int>, attr map<text, int>)");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, body, tags'}");
            try
            {
                for (int i = 0; i < 60; i++)
                {
                    String step = write();
                    steps.add(step);
                    try
                    {
                        execute(step);
                    }
                    catch (InvalidRequestException e)
                    {
                        if (!step.contains("nums["))
                            throw e;
                    }
                    if (random.nextInt(2) == 0)
                    {
                        steps.add("-- flush");
                        flush();
                    }
                    if (random.nextInt(12) == 0)
                    {
                        steps.add("-- compact some");
                        compactSome();
                    }
                    if (i < 4)
                        continue;
                    for (int n = 0; n < 6; n++)
                        checkSort();
                    checkRanked();
                }
            }
            catch (Throwable t)
            {
                throw new AssertionError("seed " + seed + ":\n" + String.join(";\n", steps), t);
            }
        }
    }

    /**
     * Writes and deletions of a few entries of collections, whose parts can take away what the others have.
     */
    @Test
    public void testMissingValues() throws Throwable
    {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        for (long seed = System.nanoTime(); System.nanoTime() < end; seed++)
        {
            random = new Random(seed);
            DividedRows.minMatches = random.nextBoolean() ? 1 : 4096;
            DividedRows.lookUps = DividedRows.LookUpsOfOrder.values()[random.nextInt(3)];
            List<String> steps = new ArrayList<>();
            createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, title text, body text, tags set<text>, nums list<int>, attr map<text, int>)");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
            for (int id = 0; id < 12; id++)
                execute("UPDATE %s USING TIMESTAMP 1 SET b = 1 WHERE id = ?", id);
            for (int part = 0; part < 4; part++)
            {
                for (int i = 0; i < 24; i++)
                {
                    String write = of("UPDATE %s USING TIMESTAMP T SET attr['x'] = 1", "UPDATE %s USING TIMESTAMP T SET attr['y'] = 1", "DELETE attr['x'] FROM %s USING TIMESTAMP T", "DELETE attr['y'] FROM %s USING TIMESTAMP T",
                                      "UPDATE %s USING TIMESTAMP T SET attr = {'x': 1}", "UPDATE %s USING TIMESTAMP T SET attr = {'y': 1}", "DELETE attr FROM %s USING TIMESTAMP T",
                                      "UPDATE %s USING TIMESTAMP T SET tags = tags + {'k'}", "UPDATE %s USING TIMESTAMP T SET tags = tags - {'k'}", "UPDATE %s USING TIMESTAMP T SET tags = {'m'}", "UPDATE %s USING TIMESTAMP T SET tags = tags - {'m'}",
                                      "UPDATE %s USING TIMESTAMP T SET nums = [1]", "UPDATE %s USING TIMESTAMP T SET nums = nums + [2]", "UPDATE %s USING TIMESTAMP T SET nums = nums - [1]", "DELETE FROM %s USING TIMESTAMP T")
                                   .replace("TIMESTAMP T", "TIMESTAMP " + (2 + random.nextInt(8))) + " WHERE id = " + random.nextInt(12);
                    steps.add(write);
                    execute(write);
                }
                if (part < 3 || random.nextBoolean())
                {
                    steps.add("-- flush");
                    flush();
                }
            }
            Map<Integer, Map<String, Object>> rows = rows();
            for (String path : new String[]{ "attr", "attr.x", "tags", "nums", "nums.0", "nums.1" })
            {
                List<Integer> expected = rows.keySet().stream().filter(id -> !rows.get(id).containsKey(path)).collect(Collectors.toList());
                List<Integer> found = ids("SELECT id FROM %s WHERE expr(" + index + ", '{\"filter\": {\"" + path + "\": {\"$exists\": false}}}')");
                assertThat(found).as("seed " + seed + ", " + path + " of " + rows + ":\n" + String.join(";\n", steps)).isEqualTo(expected);
            }
        }
    }

    private void compactSome()
    {
        List<Descriptor> all = new ArrayList<>();
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
            all.add(sstable.descriptor);
        if (all.size() < 2)
            return;
        Collections.shuffle(all, random);
        FBUtilities.waitOnFuture(CompactionManager.instance.submitUserDefined(getCurrentColumnFamilyStore(), all.subList(0, 2 + random.nextInt(all.size() - 1)), CompactionManager.NO_GC));
    }

    private String of(String... values)
    {
        return values[random.nextInt(values.length)];
    }

    private String write()
    {
        String at = " USING TIMESTAMP " + (1 + random.nextInt(40));
        String key = " WHERE id = " + random.nextInt(4);
        switch (random.nextInt(12))
        {
            case 0:
            case 1:
                return "UPDATE %s" + at + " SET " + of("a", "b") + " = " + random.nextInt(4) + key;
            case 2:
                return "UPDATE %s" + at + " SET tags = tags " + of("+", "-") + " {'" + of("k", "m", "p") + "'}" + key;
            case 3:
                return "UPDATE %s" + at + " SET nums = " + of("nums + [1]", "nums + [2]", "[3] + nums", "[0] + nums", "nums - [1]", "[2, 1]") + key;
            case 4:
                return "UPDATE %s" + at + " SET nums[0] = " + of("null", "2") + key;
            case 5:
                return "UPDATE %s" + at + " SET " + of("attr['x'] = null", "attr['x'] = 1", "attr['x'] = 2", "attr['y'] = 3", "attr['y'] = null", "attr = {'x': 3}", "attr = {'y': 4}") + key;
            case 6:
            case 7:
                return "DELETE " + of("a", "b", "tags", "nums", "attr", "title", "body") + " FROM %s" + at + key;
            case 8:
            case 9:
                return "DELETE FROM %s" + at + key;
            case 10:
                return "UPDATE %s" + at + " SET " + of("title", "body") + " = '" + of("red", "blue", "red fox") + '\'' + key;
            default:
                return "INSERT INTO %s (id, a, b, tags) VALUES (" + random.nextInt(4) + ", 1, 2, {'" + of("k", "m") + "', 'n'})" + at;
        }
    }

    private Map<Integer, Map<String, Object>> rows() throws Throwable
    {
        Map<Integer, Map<String, Object>> rows = new LinkedHashMap<>();
        for (UntypedResultSet.Row row : execute("SELECT * FROM %s"))
        {
            Map<String, Object> values = new TreeMap<>();
            for (String name : new String[]{ "a", "b" })
            {
                if (row.has(name))
                    values.put(name, row.getInt(name));
            }
            for (String name : new String[]{ "title", "body" })
            {
                if (row.has(name))
                    values.put(name, row.getString(name));
            }
            if (row.has("tags"))
                put(values, "tags", new TreeSet<>(row.getSet("tags", UTF8Type.instance)));
            if (row.has("nums"))
                put(values, "nums", row.getList("nums", Int32Type.instance));
            if (row.has("attr"))
                values.put("attr", row.getMap("attr", UTF8Type.instance, Int32Type.instance));
            if (row.has("attr") && row.getMap("attr", UTF8Type.instance, Int32Type.instance).containsKey("x"))
                values.put("attr.x", row.getMap("attr", UTF8Type.instance, Int32Type.instance).get("x"));
            rows.put(row.getInt("id"), values);
        }
        return rows;
    }

    private static void put(Map<String, Object> values, String name, Collection<?> elements)
    {
        values.put(name, elements);
        int i = 0;
        for (Object element : elements)
            values.put(name + '.' + i++, element);
    }

    @SuppressWarnings("unchecked")
    private void checkSort() throws Throwable
    {
        String path = of(PATHS);
        boolean isDescending = random.nextBoolean();
        String filter = random.nextInt(3) == 0 ? "\"filter\": {\"" + of("a", "tags", "nums", "nums.0", "nums.1", "attr", "attr.x", "title") + "\": {\"$exists\": false}}, " : of("", "", "\"filter\": {\"b\": {\"$exists\": true}}, ", "\"filter\": {\"a\": 1}, ", "\"filter\": {\"tags\": \"m\"}, ", "\"filter\": {\"a\": {\"$ne\": 1}}, ");
        String expression = '{' + filter + "\"sort\": {\"" + path + "\": " + (isDescending ? -1 : 1) + "}}";
        Map<Integer, Map<String, Object>> rows = rows();
        List<Integer> expected = rows.entrySet().stream().filter(row -> matches(filter, row.getValue())).map(Map.Entry::getKey).collect(Collectors.toList());
        Comparator<Integer> order = Comparator.comparing(id -> (Comparable<Object>) rows.get(id).get(path), Comparator.nullsFirst(Comparator.naturalOrder()));
        expected.sort(isDescending ? order.reversed() : order);
        assertSame(expression, expected, rows, false);
    }

    private static boolean matches(String filter, Map<String, Object> row)
    {
        if (filter.isEmpty())
            return true;
        if (filter.contains("false"))
            return !row.containsKey(filter.split("\"")[3]);
        if (filter.contains("exists"))
            return row.containsKey("b");
        if (filter.contains("tags"))
            return row.containsKey("tags") && ((Collection<?>) row.get("tags")).contains("m");
        return filter.contains("$ne") != Integer.valueOf(1).equals(row.get("a"));
    }

    private void checkRanked() throws Throwable
    {
        String expression = "{\"sort\": {\"$search\": {\"query\": \"red k\", \"path\": [\"title\", \"body\", \"tags\"], \"matchCriteria\": \"any\"}}}";
        Map<Integer, Map<String, Object>> rows = rows();
        List<Integer> expected = new ArrayList<>();
        for (Map.Entry<Integer, Map<String, Object>> row : rows.entrySet())
        {
            Map<String, Object> values = row.getValue();
            if (String.valueOf(values.get("title")).contains("red") || String.valueOf(values.get("body")).contains("red") || values.containsKey("tags") && ((Collection<?>) values.get("tags")).contains("k"))
                expected.add(row.getKey());
        }
        assertSame(expression, expected, rows, true);
    }

    private void assertSame(String expression, List<Integer> expected, Map<Integer, Map<String, Object>> rows, boolean inAnyOrder) throws Throwable
    {
        List<Integer> found = new ArrayList<>();
        for (UntypedResultSet.Row row : executeSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 100", expression))
            found.add(row.getInt("id"));
        List<Integer> wanted = new ArrayList<>(expected);
        if (inAnyOrder)
        {
            Collections.sort(found);
            Collections.sort(wanted);
        }
        if (!found.equals(wanted))
            throw new AssertionError(expression + " found " + found + " and not " + wanted + " of " + rows);
    }
}
