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
import java.util.stream.Collectors;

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

/**
 * Sorts of few rows in many parts, with write times in no relation to the order of the writes, and many deletions.
 */
public class PlacesOfDividedRowsTest extends JsonIndexTester
{
    private static final String[] PATHS = { "a", "b", "tags.0", "tags.1", "nums.0", "nums.1", "attr.x", "title" };
    private Random random;

    @BeforeClass
    public static void allowRows()
    {
        CassandraRelevantProperties.JSON_INDEX_ROWS.setBoolean(true);
    }

    @Test
    public void testPlaces() throws Throwable
    {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        for (long seed = System.nanoTime(); System.nanoTime() < end; seed++)
        {
            random = new Random(seed);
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
                    for (int n = 0; n < 4; n++)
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
                return "UPDATE %s" + at + " SET attr['x'] = " + of("null", "1", "2") + key;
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
        String filter = of("", "", "\"filter\": {\"b\": {\"$exists\": true}}, ", "\"filter\": {\"a\": 1}, ", "\"filter\": {\"tags\": \"m\"}, ", "\"filter\": {\"a\": {\"$ne\": 1}}, ");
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
        for (UntypedResultSet.Row row : execute("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 100", expression))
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
