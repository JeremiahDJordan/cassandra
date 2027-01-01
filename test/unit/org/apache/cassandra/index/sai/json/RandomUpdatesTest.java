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
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Searches and counts of rows that were updated in several SSTables and memtables, compared with a read of the table. Many writes have the same timestamp.
 */
public class RandomUpdatesTest extends JsonIndexTester
{
    private static final int ROWS = 60;
    private static final long NANOS = 40_000_000_000L;

    private final Map<String, Predicate<UntypedResultSet.Row>> filters = new LinkedHashMap<>();

    @BeforeClass
    public static void allowRows()
    {
        CassandraRelevantProperties.JSON_INDEX_ROWS.setBoolean(true);
    }

    @After
    public void restore()
    {
        DividedRows.lookUps = DividedRows.LookUpsOfOrder.BY_PRICE;
    }

    private static int number(UntypedResultSet.Row row, String column)
    {
        return row.has(column) ? row.getInt(column) : Integer.MIN_VALUE;
    }

    private static Set<Integer> numbers(UntypedResultSet.Row row, String column)
    {
        return row.has(column) ? row.getSet(column, Int32Type.instance) : Collections.emptySet();
    }

    private static Map<String, Integer> map(UntypedResultSet.Row row)
    {
        return row.has("m") ? row.getMap("m", UTF8Type.instance, Int32Type.instance) : Collections.emptyMap();
    }

    private static boolean hasWord(UntypedResultSet.Row row, String column, String word)
    {
        return row.has(column) && Arrays.asList(row.getString(column).split(" ")).contains(word);
    }

    private void makeFilters()
    {
        filters.put("{}", row -> true);
        filters.put("{'a': 1}", row -> number(row, "a") == 1);
        filters.put("{'a': {'$in': [1, 2]}}", row -> number(row, "a") == 1 || number(row, "a") == 2);
        filters.put("{'a': {'$gte': 1}}", row -> number(row, "a") >= 1);
        filters.put("{'a': {'$ne': 1}}", row -> number(row, "a") != 1);
        filters.put("{'a': {'$exists': false}}", row -> !row.has("a"));
        filters.put("{'a': {'$exists': true}}", row -> row.has("a"));
        filters.put("{'a': 1, 'b': 1}", row -> number(row, "a") == 1 && number(row, "b") == 1);
        filters.put("{'a': 1, 'b': {'$ne': 1}}", row -> number(row, "a") == 1 && number(row, "b") != 1);
        filters.put("{'$or': [{'a': 1, 'b': 1}, {'b': 2}]}", row -> number(row, "a") == 1 && number(row, "b") == 1 || number(row, "b") == 2);
        filters.put("{'$nor': [{'a': 1}, {'s': 1}]}", row -> number(row, "a") != 1 && !numbers(row, "s").contains(1));
        filters.put("{'s': 1}", row -> numbers(row, "s").contains(1));
        filters.put("{'s': {'$in': [1, 3]}}", row -> numbers(row, "s").contains(1) || numbers(row, "s").contains(3));
        filters.put("{'s': {'$all': [1, 2]}}", row -> numbers(row, "s").containsAll(List.of(1, 2)));
        filters.put("{'s': {'$nin': [1]}}", row -> !numbers(row, "s").contains(1));
        filters.put("{'s': {'$exists': false}}", row -> !row.has("s"));
        filters.put("{'s': 2, 'a': 2}", row -> numbers(row, "s").contains(2) && number(row, "a") == 2);
        filters.put("{'f': 1}", row -> numbers(row, "f").contains(1));
        filters.put("{'f': {'$exists': false}}", row -> !row.has("f"));
        filters.put("{'m.x': 1}", row -> map(row).getOrDefault("x", 0) == 1);
        filters.put("{'m.x': 1, 'b': 1}", row -> map(row).getOrDefault("x", 0) == 1 && number(row, "b") == 1);
        filters.put("{'t': {'$match': 'red'}}", row -> hasWord(row, "t", "red"));
        filters.put("{'t': {'$match': 'red'}, 'a': 1}", row -> hasWord(row, "t", "red") && number(row, "a") == 1);
        filters.put("{'t, u': {'$match': {'query': 'red blue', 'matchCriteria': 'all'}}}", row -> (hasWord(row, "t", "red") || hasWord(row, "u", "red")) && (hasWord(row, "t", "blue") || hasWord(row, "u", "blue")));
        filters.put("{'id': {'$gte': 30}}", row -> row.getInt("id") >= 30);
        filters.put("{'id': {'$gte': 30}, 'a': 1}", row -> row.getInt("id") >= 30 && number(row, "a") == 1);
    }

    private static Object numberOrNull(Random random)
    {
        return random.nextInt(5) == 0 ? null : random.nextInt(4);
    }

    private static Set<Integer> someNumbers(Random random)
    {
        Set<Integer> numbers = new TreeSet<>();
        for (int i = random.nextInt(3); i >= 0; i--)
            numbers.add(random.nextInt(4));
        return numbers;
    }

    private static String words(Random random)
    {
        return random.nextInt(5) == 0 ? null : List.of("red", "blue", "red blue", "green").get(random.nextInt(4));
    }

    private String write(Random random, int kind, long time)
    {
        int id = random.nextInt(ROWS);
        String using = " USING TIMESTAMP " + time;
        String update = "UPDATE %s" + using + " SET ";
        String where = " WHERE id = ";
        Object value = numberOrNull(random);
        switch (kind)
        {
            case 0: return update + "a = " + value + where + id;
            case 1: return update + "b = " + value + where + id;
            case 2: return update + "s = s + " + text(someNumbers(random)) + where + id;
            case 3: return update + "s = s - " + text(someNumbers(random)) + where + id;
            case 4: return update + "s = " + (random.nextInt(4) == 0 ? "null" : text(someNumbers(random))) + where + id;
            case 5: return update + "m['x'] = " + value + where + id;
            case 6: return update + "m = " + (random.nextInt(4) == 0 ? "null" : "{'x': " + random.nextInt(3) + ", 'y': 1}") + where + id;
            case 7: return update + "t = " + quoted(words(random)) + where + id;
            case 8: return update + "u = " + quoted(words(random)) + where + id;
            case 9: return update + "f = " + text(someNumbers(random)) + where + id;
            case 10: return "DELETE FROM %s" + using + where + id;
            case 11: return "DELETE a, s FROM %s" + using + where + id;
            case 12: return "INSERT INTO %s (id, a) VALUES (" + id + ", " + value + ')' + using;
            default: return "INSERT INTO %s (id, a, b, s, f, m, t, u) VALUES (" + id + ", " + value + ", " + numberOrNull(random) + ", " + text(someNumbers(random)) + ", " + text(someNumbers(random)) + ", {'x': 1}, "
                            + quoted(words(random)) + ", " + quoted(words(random)) + ')' + using;
        }
    }

    private static String text(Set<Integer> numbers)
    {
        return numbers.toString().replace('[', '{').replace(']', '}');
    }

    private static String quoted(String words)
    {
        return words == null ? null : '\'' + words + '\'';
    }

    @Test
    public void testCountsAndSearches() throws Throwable
    {
        makeFilters();
        long end = System.nanoTime() + NANOS;
        long seed = System.nanoTime();
        for (int tables = 0; System.nanoTime() < end; tables++)
            check(seed + tables);
    }

    private void check(long seed) throws Throwable
    {
        Random random = new Random(seed);
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, s set<int>, f frozen<set<int>>, m map<text, int>, t text, u text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 't, u'}");
        DividedRows.lookUps = DividedRows.LookUpsOfOrder.values()[random.nextInt(3)];
        List<String> writes = new ArrayList<>();
        // in some tables each SSTable is newer than those before, in the others the times are mixed
        boolean isInOrder = random.nextBoolean();
        long time = 1000;
        for (int part = 0; part < 6; part++)
        {
            time += isInOrder ? 1 + random.nextInt(2) : 0;
            // many parts have only some columns
            int first = random.nextInt(14);
            int kinds = part == 0 ? 14 : 1 + random.nextInt(4);
            for (int i = 10 + random.nextInt(ROWS); i > 0; i--)
            {
                String write = part == 0 && random.nextInt(4) > 0 ? write(random, 13, time) : write(random, (first + random.nextInt(kinds)) % 14, isInOrder ? time : 1000 + random.nextInt(4));
                writes.add(write);
                execute(write);
            }
            if (random.nextInt(3) == 0)
                check(random, writes, seed);
            if (part < 5 || random.nextBoolean())
            {
                flush();
                writes.add("-- flush");
            }
            check(random, writes, seed);
            if (random.nextInt(12) == 0)
            {
                compact();
                writes.add("-- compact");
                check(random, writes, seed);
            }
        }
    }

    private void check(Random random, List<String> writes, long seed) throws Throwable
    {
        List<UntypedResultSet.Row> rows = new ArrayList<>();
        execute("SELECT * FROM %s").forEach(rows::add);
        for (Map.Entry<String, Predicate<UntypedResultSet.Row>> filter : filters.entrySet())
        {
            Set<Integer> expected = new TreeSet<>();
            for (UntypedResultSet.Row row : rows)
            {
                if (filter.getValue().test(row))
                    expected.add(row.getInt("id"));
            }
            String json = filter.getKey().replace('\'', '"');
            String as = "seed " + seed + ", " + json + " after\n" + String.join(";\n", writes);
            assertThat(executeLocalSearch("SELECT count(*) FROM %s WHERE expr(" + index + ", ?)", "{\"filter\": " + json + '}').one().getLong("count")).as(as).isEqualTo(expected.size());
            String sort = List.of("", ", \"sort\": {\"a\": 1}", ", \"sort\": {\"b\": -1}", ", \"sort\": {\"b\": 1, \"a\": -1}", ", \"sort\": {\"$search\": {\"query\": \"red\", \"path\": \"t\"}}").get(random.nextInt(5));
            if (sort.contains("$search"))
                expected.retainAll(ids(rows, row -> hasWord(row, "t", "red")));
            Set<Integer> found = new TreeSet<>();
            int size = 0;
            for (UntypedResultSet.Row row : executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 100", "{\"filter\": " + json + sort + '}'))
            {
                found.add(row.getInt("id"));
                size++;
            }
            assertThat(found).as(sort + ", " + as).isEqualTo(expected);
            assertThat(size).as(sort + ", " + as).isEqualTo(expected.size());
        }
    }

    private static Set<Integer> ids(List<UntypedResultSet.Row> rows, Predicate<UntypedResultSet.Row> matches)
    {
        Set<Integer> ids = new TreeSet<>();
        for (UntypedResultSet.Row row : rows)
        {
            if (matches.test(row))
                ids.add(row.getInt("id"));
        }
        return ids;
    }
}
