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
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.regex.Pattern;

import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import com.datastax.driver.core.exceptions.InvalidQueryException;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.QueryCancelledException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.JsonCQLTester;
import org.apache.cassandra.index.json.search.SearchTooExpensiveException;
import org.apache.cassandra.utils.JsonUtils;

import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code $like}, {@code $fuzzy} and {@code $regexp} on a table, compared with rows found by hand or by a look at all of them.
 */
@RunWith(Parameterized.class)
public class PatternQueriesTest extends JsonCQLTester
{
    /** The paths with keys for patterns. */
    @Parameterized.Parameter
    public String patternPaths;

    @Parameterized.Parameters(name = "patterns={0}")
    public static List<String> patternPaths()
    {
        return List.of("", "sku, title, t, long");
    }

    private static final String[] WORDS = { "red", "blue", "shoe", "shoes", "running", "gärten", "😀", "Velo", "Solara" };

    private String index;

    private void createTableWithIndex()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + '\'' +
                            (patternPaths.isEmpty() ? "" : " WITH OPTIONS = {'pattern_paths': '" + patternPaths + "'}"));
    }

    private void insert(String id, String doc)
    {
        execute("INSERT INTO %s (id, doc) VALUES (?, ?)", id, doc);
    }

    private String select(String expression)
    {
        // a % is one of a format otherwise
        return "SELECT id FROM %s WHERE expr(" + index + ", '" + expression.replace("'", "''").replace("%", "%%") + "')";
    }

    private List<String> ids(String expression, int pageSize)
    {
        Iterable<UntypedResultSet.Row> result = searchRows(select(expression), pageSize);
        List<String> ids = new ArrayList<>();
        for (UntypedResultSet.Row row : result)
            ids.add(row.getString("id"));
        return ids;
    }

    private void assertFilter(String filter, String... expected)
    {
        for (int pageSize : new int[]{ 1, 100 })
            assertThat(ids("{\"filter\": " + filter + '}', pageSize)).as(filter).containsExactlyInAnyOrder(expected);
    }

    @Test
    public void testUuidAndString()
    {
        createTableWithIndex();
        String text = "\"81234567-89ab-cdef-0123-456789abcdef\"";
        String uuid = "{\"$uuid\":" + text + "}";
        String asUuid = "{\"sku\":" + uuid + "}";
        String asText = "{\"sku\":" + text + "}";
        insert("a", asUuid);
        insert("b", asText);
        insert("c", "{\"sku\":[" + uuid + "]}");
        insert("d", "{\"sku\":[" + uuid + "," + text + "]}");
        insert("e", asUuid);
        insert("f", asText);
        assertFilter(asUuid, "a", "c", "d", "e");
        assertFilter("{\"sku\":{\"$like\":\"81234567%\"}}", "b", "d", "f");
        assertFilter("{\"sku\":{\"$fuzzy\":" + text + "}}", "b", "d", "f");
        flush();

        insert("a", asText);
        insert("b", asUuid);
        execute("DELETE FROM %s WHERE id = 'e'");
        execute("DELETE doc FROM %s WHERE id = 'f'");
        for (int i = 0; i < 3; i++)
        {
            assertFilter(asUuid, "b", "c", "d");
            assertFilter(asText, "a", "d");
            assertFilter("{\"sku\":{\"$like\":\"81234567%\"}}", "a", "d");
            assertFilter("{\"sku\":{\"$fuzzy\":" + text + "}}", "a", "d");
            if (i == 0)
                flush();
            else if (i == 1)
                compact();
        }
    }

    @Test
    public void testAnswersByHand()
    {
        createTableWithIndex();
        String longText = "0123456789".repeat(13);
        insert("A", "{\"sku\":\"MX-4410-B\",\"t\":[\"ab\",\"cd\"],\"n\":4410}");
        insert("B", "{\"sku\":null}");
        insert("C", "{\"sku\":\"mx_4410\"}");
        insert("D", "{}");
        insert("E", "{\"sku\":\"\"}");
        insert("F", "{\"sku\":\"a%b\"}");
        insert("G", "{\"sku\":\"é\uD834\uDD1Ex\"}");
        insert("H", "{\"long\":\"" + longText + "x\"}");
        insert("I", "{\"long\":\"" + longText + "yellow\"}");
        for (int i = 0; i < 3; i++)
        {
            assertFilter("{\"sku\":{\"$like\":\"%4410%\"}}", "A", "C");
            assertFilter("{\"sku\":{\"$like\":\"MX%\"}}", "A");
            assertFilter("{\"sku\":{\"$like\":\"mx_4410\"}}", "C");
            assertFilter("{\"sku\":{\"$like\":\"mx!_%\",\"$escape\":\"!\"}}", "C");
            assertFilter("{\"sku\":{\"$like\":\"__x\"}}", "G");
            assertFilter("{\"$not\":{\"sku\":{\"$like\":\"%4410%\"}}}", "B", "D", "E", "F", "G", "H", "I");
            assertFilter("{\"n\":{\"$like\":\"44%\"}}");
            assertFilter("{\"t\":{\"$like\":\"c%\"}}", "A");
            assertFilter("{\"t\":{\"$like\":\"%b%c%\"}}");
            assertFilter("{\"sku\":{\"$like\":\"a!%b\",\"$escape\":\"!\"}}", "F");
            assertFilter("{\"sku\":{\"$like\":\"_%\"}}", "A", "C", "F", "G");
            assertFilter("{\"sku\":{\"$fuzzy\":\"MX-4401-B\"}}", "A");
            assertFilter("{\"sku\":{\"$fuzzy\":\"NX-4410-B\"}}");
            assertFilter("{\"sku\":{\"$fuzzy\":{\"value\":\"NX-4410-B\",\"prefixLength\":0}}}", "A");
            // the index has the first 128 bytes of these
            assertFilter("{\"long\":{\"$like\":\"%yellow\"}}", "I");
            assertFilter("{\"long\":{\"$like\":\"" + longText + "%w\"}}", "I");
            assertFilter("{\"long\":{\"$like\":\"" + longText + "_\"}}", "H");
            assertFilter("{\"long\":{\"$like\":\"0%789%\"}}", "H", "I");
            assertFilter("{\"$or\":[{\"sku\":{\"$like\":\"%x\"}},{\"n\":4410}]}", "A", "G");
            assertFilter("{\"sku\":{\"$like\":\"%4410%\",\"$ne\":\"mx_4410\"}}", "A");
            assertThat(ids("{\"filter\":{\"sku\":{\"$like\":\"%4410%\"}},\"sort\":{\"sku\":-1}}", 1)).containsExactly("C", "A");
            assertThat(ids("{\"filter\":{\"sku\":{\"$like\":\"_%\"}},\"sort\":{\"sku\":1}}", 1)).containsExactly("A", "F", "C", "G");
            if (i == 0)
                flush();
            else
                compact();
        }
        for (String filter : new String[]{ "{\"sku\":{\"$like\":\"%\"}}", "{\"sku\":{\"$like\":\"\"}}", "{\"sku\":{\"$like\":5}}", "{\"_id\":{\"$like\":\"A%\"}}" })
            assertThatThrownBy(() -> ids("{\"filter\": " + filter + '}', 10)).as(filter).isInstanceOf(InvalidRequestException.class);
    }

    @Test
    public void testRegularExpressions()
    {
        createTableWithIndex();
        String longText = "0123456789".repeat(13);
        insert("A", "{\"sku\":\"MX-4410-B\",\"t\":[\"ab\",\"cd\"],\"n\":4410}");
        insert("B", "{\"sku\":null}");
        insert("C", "{\"sku\":\"mx_4410\",\"t\":[]}");
        insert("D", "{\"sku\":\"\",\"t\":[\"\"]}");
        insert("E", "{\"sku\":\"two\\nlines\"}");
        insert("F", "{\"long\":\"" + longText + "x\"}");
        insert("G", "{\"long\":\"" + longText + "yellow\"}");
        for (int i = 0; i < 3; i++)
        {
            assertFilter("{\"sku\":{\"$regexp\":\"(MX|mx).[0-9]+(-B)?\"}}", "A", "C");
            assertFilter("{\"sku\":{\"$regexp\":\"MX-.*\"}}", "A");
            assertFilter("{\"sku\":{\"$regexp\":\"4410\"}}");
            assertFilter("{\"sku\":{\"$regexp\":\".*4410.*\"}}", "A", "C");
            assertFilter("{\"sku\":{\"$regexp\":\"mx_4410\"}}", "C");
            assertFilter("{\"sku\":{\"$regexp\":\".*\"}}", "A", "C", "D", "E");
            assertFilter("{\"sku\":{\"$regexp\":\".+\"}}", "A", "C", "E");
            assertFilter("{\"sku\":{\"$regexp\":\"\"}}", "D");
            assertFilter("{\"$not\":{\"sku\":{\"$regexp\":\".*\"}}}", "B", "F", "G");
            // an expression that matches nothing
            assertFilter("{\"sku\":{\"$regexp\":\"[^\\\\w\\\\W]\"}}");
            assertFilter("{\"$not\":{\"sku\":{\"$regexp\":\"[^\\\\w\\\\W]\"}}}", "A", "B", "C", "D", "E", "F", "G");
            assertFilter("{\"n\":{\"$regexp\":\"44.*\"}}");
            assertFilter("{\"t\":{\"$regexp\":\"c.\"}}", "A");
            assertFilter("{\"t\":{\"$regexp\":\".*\"}}", "A", "D");
            assertFilter("{\"t\":{\"$regexp\":\"\"}}", "D");
            // the index has the first 128 bytes of these
            assertFilter("{\"long\":{\"$regexp\":\"[0-9]*yel+ow\"}}", "G");
            assertFilter("{\"long\":{\"$regexp\":\"" + longText + "x\"}}", "F");
            assertFilter("{\"long\":{\"$regexp\":\"" + longText + "\"}}");
            assertFilter("{\"$or\":[{\"sku\":{\"$regexp\":\"(two.*)?\"}},{\"n\":4410}]}", "A", "D", "E");
            assertThat(ids("{\"filter\":{\"sku\":{\"$regexp\":\".*\"}},\"sort\":{\"sku\":-1}}", 1)).containsExactly("E", "C", "A", "D");
            if (i == 0)
                flush();
            else
                compact();
        }
    }

    /**
     * The same rows as with an index on a column that has the same strings.
     */
    @Test
    public void testRegularExpressionsAsInCql()
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, doc text, title text)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (title) USING 'sai'");
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + '\'' +
                            (patternPaths.isEmpty() ? "" : " WITH OPTIONS = {'pattern_paths': '" + patternPaths + "'}"));
        Random random = new Random(3);
        String[] titles = { "", "a", "Error", "error 404", "err.404", "two\nlines", "100%", "a\\b", "\"quoted\"", "\uFFFF" };
        for (int id = 0; id < 200; id++)
        {
            String title = id < titles.length ? titles[id] : text(random);
            execute("INSERT INTO %s (id, doc, title) VALUES (?, ?, ?)", id, "{\"title\":" + JsonUtils.writeAsJsonString(title) + '}', title);
            if (id == 100)
                flush();
        }
        String[] expressions = { ".*", ".+", "", "()", ".", "[^a-z]*", "err.*", "(E|e)rror( [0-9]{3})?", "err\\.404", ".*[0-9]%?", ".*\\\\.*", "\\\"quoted\\\"", "[\\s\\S]*\n.*",
                                 "(red|blue)( .*)?", ".*shoes?", ".*running shoe.*", "x*(red|Velo)", ".*g.rten.*", "(\uD83D\uDE00 ?)+", "\\w+ \\w+", "\uFFFF", "none" };
        for (int i = 0; i < 2; i++)
        {
            int found = 0;
            for (String expression : expressions)
            {
                Object[][] expected = getRows(execute("SELECT id FROM %s WHERE title REGEX ?", expression));
                String filter = "{\"filter\":{\"title\":{\"$regexp\":" + JsonUtils.writeAsJsonString(expression) + "}}}";
                assertRowsIgnoringOrder(executeSearch("SELECT id FROM %s WHERE expr(" + index + ", ?)", filter), expected);
                found += expected.length;
            }
            assertThat(found).isGreaterThan(600);
            flush();
        }
    }

    /**
     * The strings are compared before the first row is found, so the time is looked at meanwhile, and not only the steps.
     */
    @Test
    public void testReadWhoseTimeIsOver()
    {
        createTableWithIndex();
        // a path without keys for patterns, for which all strings have to be compared
        String longText = "0123456789".repeat(10);
        for (int i = 0; i < 1000; i++)
            insert("k" + i, "{\"code\":\"" + longText + i + "\"}");
        String wanted = select("{\"filter\":{\"code\":{\"$like\":\"%0_none\"}}}");
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 1))
        {
            for (int i = 0; i < 2; i++)
            {
                assertThatThrownBy(() -> read(wanted, 60)).isInstanceOf(SearchTooExpensiveException.class);
                assertThatThrownBy(() -> read(wanted, 1)).isInstanceOf(QueryCancelledException.class);
                flush();
            }
        }
    }

    /**
     * A client learns which pattern is too expensive, and what helps.
     */
    /**
     * The first page doesn't go over all strings, also where a row has several of them.
     */
    @Test
    public void testFirstPageOfManyMatches()
    {
        createTableWithIndex();
        for (int i = 0; i < 20_000; i++)
            insert("k" + i, "{\"items\": [{\"a\": \"other" + i + "\"}, {\"a\": \"running" + i + "\"}], \"b\": \"running" + i + "\"}");
        flush();
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 100_000))
        {
            for (String path : List.of("b", "items.0.a", "items.1.a"))
                assertThat(executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 10", "{\"filter\": {\"" + path + "\": {\"$like\": \"" + (path.contains("0") ? "o" : "r") + "%\"}}}").size()).as(path).isEqualTo(10);
        }
    }

    @Test
    public void testPatternThatIsTooExpensive()
    {
        createTableWithIndex();
        for (int i = 0; i < 3000; i++)
            insert("k" + i, "{\"code\":\"a long name with the number " + i + "\",\"n\":" + i + '}');
        for (int i = 0; i < 2; i++)
        {
            // to compare all strings takes more than 15,000, and to read a row 5,000
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 12_000))
            {
                assertThatThrownBy(() -> executeNet("SELECT id FROM %s WHERE doc.code LIKE '%%word%%'"))
                .isInstanceOf(InvalidQueryException.class)
                .hasMessage("The search on index " + index + " is too expensive. The pattern '%word%' at 'code' may have to be compared with too many strings. " +
                            "Give it more letters in a row, best at its beginning. To have 'code' in the pattern_paths of the index helps. " +
                            "Another condition in the filter helps as well.");
                assertThat(ids("{\"filter\":{\"n\":7}}", 100)).containsExactly("k7");
                // each number of three digits is near, and their rows are read
                String near = "doc.code FUZZY 'a long name with the number 100'";
                assertThatThrownBy(() -> executeNet("SELECT id FROM %s WHERE " + near))
                .isInstanceOf(InvalidQueryException.class).hasMessageContaining("fuzzy text 'a long name with the number 100' at 'code'").hasMessageContaining("Allow fewer edits. ");
                assertThatThrownBy(() -> executeNet("SELECT id FROM %s WHERE NOT (" + near + ')'))
                .isInstanceOf(InvalidQueryException.class).hasMessageContaining("fuzzy text 'a long name with the number 100' at 'code'");
            }
            assertThat(ids("{\"filter\":{\"code\":{\"$like\":\"%word%\"}}}", 100)).isEmpty();
            flush();
        }
    }

    /**
     * Reads rows as a replica does, ten seconds after the start of the query.
     */
    private void read(String select, int timeoutInSeconds)
    {
        ReadCommand command = searchCommand(select);
        command.setMonitoringTime(approxTime.now() - TimeUnit.SECONDS.toNanos(10), false, TimeUnit.SECONDS.toNanos(timeoutInSeconds), TimeUnit.SECONDS.toNanos(timeoutInSeconds));
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator rows = command.executeLocally(controller))
        {
            while (rows.hasNext())
                rows.next().close();
        }
    }

    private static String text(Random random)
    {
        if (random.nextInt(20) == 0)
            return "x".repeat(random.nextInt(140)) + WORDS[random.nextInt(WORDS.length)];
        List<String> words = new ArrayList<>();
        for (int i = random.nextInt(4); i >= 0; i--)
            words.add(WORDS[random.nextInt(WORDS.length)]);
        return String.join(" ", words);
    }

    /** The document and the strings at its path {@code title}. */
    private static String document(Random random, List<String> strings)
    {
        String start = "{\"price\":" + random.nextInt(30);
        switch (random.nextInt(12))
        {
            case 0:
                return start + '}';
            case 1:
                return start + ",\"title\":{\"title\":\"red\"}}";
            case 2:
            case 3:
                List<String> elements = new ArrayList<>(List.of("5"));
                for (int i = random.nextInt(3); i > 0; i--)
                {
                    strings.add(text(random));
                    elements.add('"' + strings.get(strings.size() - 1) + '"');
                }
                return start + ",\"title\":[" + String.join(",", elements) + "]}";
            default:
                strings.add(text(random));
                return start + ",\"title\":\"" + strings.get(0) + "\"}";
        }
    }

    private static String pattern(Random random)
    {
        String word = WORDS[random.nextInt(WORDS.length)];
        String other = WORDS[random.nextInt(WORDS.length)];
        switch (random.nextInt(6))
        {
            case 0:
                return word + '%';
            case 1:
                return '%' + word;
            case 2:
                return '%' + word + '%';
            case 3:
                return word.substring(0, 1) + '%' + other + '%';
            case 4:
                return '%' + word + '_' + other + '%';
            default:
                return "xx%" + word;
        }
    }

    private static Predicate<String> like(String pattern)
    {
        StringBuilder regex = new StringBuilder();
        pattern.codePoints().forEach(c -> regex.append(c == '%' ? ".*" : c == '_' ? "." : Pattern.quote(Character.toString(c))));
        return Pattern.compile(regex.toString()).asMatchPredicate();
    }

    @Test
    public void testRandomDocuments()
    {
        for (int seed = 0; seed < 4; seed++)
        {
            createTableWithIndex();
            Random random = new Random(seed);
            Map<String, List<String>> titles = new TreeMap<>();
            Map<String, Integer> prices = new TreeMap<>();
            int keys = 10 + random.nextInt(300);
            for (int round = 0; round < 10; round++)
            {
                for (int i = random.nextInt(2 * keys); i > 0; i--)
                    write(random, keys, titles, prices);
                int step = random.nextInt(5);
                if (step < 3)
                    flush();
                else if (step == 3)
                    compact();
                for (int i = 0; i < 15; i++)
                {
                    String pattern = pattern(random);
                    Predicate<String> like = like(pattern);
                    boolean isNegated = random.nextInt(5) == 0;
                    int price = random.nextBoolean() ? random.nextInt(30) : -1;
                    List<String> expected = new ArrayList<>();
                    titles.forEach((id, strings) -> {
                        if (strings.stream().anyMatch(like) != isNegated && (price < 0 || prices.get(id) == price))
                            expected.add(id);
                    });
                    String condition = random.nextBoolean() ? "{\"title\":{\"$like\":\"" + pattern + "\"}}"
                                                            : "{\"title\":{\"$regexp\":\"" + pattern.replace("%", ".*").replace('_', '.') + "\"}}";
                    if (isNegated)
                        condition = "{\"$not\":" + condition + '}';
                    if (price >= 0)
                        condition = "{\"$and\":[" + condition + ",{\"price\":" + price + "}]}";
                    String message = "seed " + seed + ", round " + round + ", " + condition;
                    int pageSize = new int[]{ 1, 5, 100 }[random.nextInt(3)];
                    assertThat(ids("{\"filter\":" + condition + '}', pageSize)).as(message).containsExactlyInAnyOrderElementsOf(expected);
                    List<String> sorted = ids("{\"filter\":" + condition + ",\"sort\":{\"price\":1}}", pageSize);
                    assertThat(sorted).as(message).containsExactlyInAnyOrderElementsOf(expected).isSortedAccordingTo((a, b) -> prices.get(a) - prices.get(b));
                }
            }
        }
    }

    private void write(Random random, int keys, Map<String, List<String>> titles, Map<String, Integer> prices)
    {
        String id = "k" + random.nextInt(keys);
        if (random.nextInt(6) == 0)
        {
            execute("DELETE FROM %s WHERE id = ?", id);
            titles.remove(id);
            return;
        }
        List<String> strings = new ArrayList<>();
        String document = document(random, strings);
        insert(id, document);
        titles.put(id, strings);
        prices.put(id, Integer.parseInt(document.replaceFirst("^\\{\"price\":(\\d+).*", "$1")));
    }

    /**
     * Rows that nobody changes are all found, each once, whatever happens to the others between the pages.
     */
    @Test
    public void testWritesBetweenPages()
    {
        createTableWithIndex();
        Random random = new Random(5);
        Set<String> kept = new HashSet<>();
        for (int i = 0; i < 400; i++)
        {
            boolean isKept = i % 2 == 0;
            insert("k" + i, "{\"title\":\"running " + i + " shoes\",\"price\":" + i % 7 + '}');
            if (isKept)
                kept.add("k" + i);
            if (i == 200)
                flush();
        }
        for (String sort : new String[]{ "", ",\"sort\":{\"price\":1}" })
        {
            Iterable<UntypedResultSet.Row> result = searchRows(select("{\"filter\":{\"title\":{\"$like\":\"%ing % shoe%\"}}" + sort + '}'), 7);
            List<String> found = new ArrayList<>();
            for (UntypedResultSet.Row row : result)
            {
                found.add(row.getString("id"));
                if (found.size() % 5 != 0)
                    continue;
                int other = random.nextInt(200) * 2 + 1;
                if (random.nextBoolean())
                    insert("k" + other, "{\"title\":\"" + (random.nextBoolean() ? "running shoes" : "running red shoes") + "\",\"price\":3}");
                else
                    execute("DELETE FROM %s WHERE id = ?", "k" + other);
                if (found.size() % 50 == 0)
                    flush();
            }
            List<String> ofKept = new ArrayList<>(found);
            ofKept.retainAll(kept);
            assertThat(ofKept).containsExactlyInAnyOrderElementsOf(kept);
        }
    }

    @Test
    public void testManyDifferentStrings()
    {
        createTableWithIndex();
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < 6000; i++)
        {
            String sku = String.format("%04d-%04d-%02d", i * 7919 % 10000, i, i % 100);
            insert("k" + i, "{\"sku\":\"" + sku + "\",\"few\":" + i % 1000 + '}');
            if (sku.contains("-44"))
                expected.add("k" + i);
            if (i == 3000)
                flush();
        }
        Collections.sort(expected);
        for (int i = 0; i < 2; i++)
        {
            List<String> found = ids("{\"filter\":{\"sku\":{\"$like\":\"%-44%\"}}}", 13);
            Collections.sort(found);
            assertThat(found).isEqualTo(expected);
            // a few rows are looked up one by one
            assertFilter("{\"sku\":{\"$like\":\"%-0123-%\"},\"few\":123}", "k123");
            assertFilter("{\"sku\":{\"$like\":\"%-0123-%\"},\"few\":124}");
            compact();
        }
    }
}
