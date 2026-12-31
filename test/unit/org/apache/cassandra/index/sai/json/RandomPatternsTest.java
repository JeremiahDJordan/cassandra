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
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.regex.Pattern;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Compares searches for patterns of words with the texts themselves, for an index of documents and one of rows.
 */
public class RandomPatternsTest extends JsonIndexTester
{
    private static final int IDS = 400;
    private static final int SEARCHES = 60;

    private final long seed = System.nanoTime();
    private final Random random = new Random(seed);
    /** By id, {@code null} for a row without one. */
    private final Map<Integer, String[]> texts = new TreeMap<>();

    @BeforeClass
    public static void allowRows()
    {
        CassandraRelevantProperties.JSON_INDEX_ROWS.setBoolean(true);
    }

    private static final class Condition
    {
        private final String json;
        private final Predicate<String[]> test;

        private Condition(String json, Predicate<String[]> test)
        {
            this.json = json;
            this.test = test;
        }
    }

    @Test
    public void testPatternsInDocuments() throws Throwable
    {
        testPatterns(false);
    }

    @Test
    public void testPatternsInRows() throws Throwable
    {
        testPatterns(true);
    }

    private void testPatterns(boolean isOfRows) throws Throwable
    {
        createTable(isOfRows ? "CREATE TABLE %s (id int PRIMARY KEY, body text, other int)" : "CREATE TABLE %s (id int PRIMARY KEY, doc text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (" + (isOfRows ? "" : "doc") + ") USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'body'}");
        for (int round = 0; round < 6; round++)
        {
            for (int i = 0; i < 250; i++)
                write(isOfRows);
            // the last ones stay in memory
            if (round < 5)
                flush();
            if (round == 3)
                compact();
            for (int i = 0; i < SEARCHES; i++)
                compare(condition(2));
        }
    }

    private void write(boolean isOfRows)
    {
        int id = random.nextInt(IDS);
        int kind = random.nextInt(10);
        if (kind == 0)
        {
            execute("DELETE FROM %s WHERE id = ?", id);
            texts.remove(id);
            return;
        }
        String[] words = kind == 1 ? null : words();
        String text = words == null ? null : String.join(" ", words);
        if (isOfRows)
            execute("INSERT INTO %s (id, body, other) VALUES (?, ?, ?)", id, text, id);
        else
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", id, text == null ? "{\"other\": 1}" : "{\"body\": \"" + text + "\"}");
        texts.put(id, words);
    }

    private String[] words()
    {
        String[] words = new String[1 + random.nextInt(12)];
        for (int i = 0; i < words.length; i++)
            words[i] = (random.nextInt(8) == 0 ? "s" : "t") + (random.nextBoolean() ? random.nextInt(3) : random.nextInt(3000));
        return words;
    }

    private Condition condition(int depth)
    {
        switch (random.nextInt(depth == 0 ? 3 : 7))
        {
            case 0:
                String word = words()[0];
                return new Condition("{\"body\": {\"$match\": \"" + word + "\"}}", text -> has(text, word));
            case 1:
            case 2:
                String pattern = List.of("t%", "s%", "t1%", "t2%", "s1%", "%1", "%22%", "t_1%", "u%").get(random.nextInt(9));
                return new Condition("{\"body\": {\"$match\": {\"like\": \"" + pattern + "\"}}}", text -> has(text, pattern.replace("%", ".*").replace('_', '.')));
            case 3:
                Condition of = condition(depth - 1);
                return new Condition("{\"$nor\": [" + of.json + "]}", of.test.negate());
            case 4:
                Condition first = condition(depth - 1);
                Condition second = condition(depth - 1);
                return new Condition("{\"$or\": [" + first.json + ", " + second.json + "]}", first.test.or(second.test));
            default:
                Condition one = condition(depth - 1);
                Condition other = condition(depth - 1);
                return new Condition("{\"$and\": [" + one.json + ", " + other.json + "]}", one.test.and(other.test));
        }
    }

    private static boolean has(String[] text, String expression)
    {
        Pattern pattern = Pattern.compile(expression);
        return text != null && Arrays.stream(text).anyMatch(word -> pattern.matcher(word).matches());
    }

    private void compare(Condition condition)
    {
        List<Integer> expected = new ArrayList<>();
        texts.forEach((id, text) -> {
            if (condition.test.test(text))
                expected.add(id);
        });
        String description = condition.json + ", seed " + seed;
        assertThat(ids("{\"filter\": " + condition.json + '}', "")).as(description).isEqualTo(expected);
        long count = executeSearch("SELECT count(*) FROM %s WHERE expr(" + index + ", ?)", "{\"filter\": " + condition.json + '}').one().getLong("count");
        assertThat(count).as(description).isEqualTo(expected.size());

        // a rank needs the word, and the filter tests its rows
        String word = "t" + random.nextInt(3);
        expected.removeIf(id -> !has(texts.get(id), word));
        String ranked = "{\"filter\": " + condition.json + ", \"sort\": {\"$search\": {\"query\": \"" + word + "\", \"path\": \"body\"}}}";
        assertThat(ids(ranked, " LIMIT 1000")).as(ranked + ", seed " + seed).isEqualTo(expected);
    }

    private List<Integer> ids(String expression, String limit)
    {
        TreeSet<Integer> ids = new TreeSet<>();
        for (UntypedResultSet.Row row : executeSearch("SELECT id FROM %s WHERE expr(" + index + ", ?)" + limit, expression))
            assertThat(ids.add(row.getInt("id"))).isTrue();
        return new ArrayList<>(ids);
    }
}
