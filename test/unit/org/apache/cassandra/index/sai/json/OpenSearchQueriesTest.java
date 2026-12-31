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

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import com.datastax.driver.core.Row;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.Test;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.JsonCQLTester;
import org.apache.cassandra.index.json.matcher.JsonMatcher;
import org.apache.cassandra.index.json.query.IdConditions;
import org.apache.cassandra.index.json.query.IdType;
import org.apache.cassandra.index.json.query.QueryExpression;
import org.apache.cassandra.index.json.query.QueryExpressionParser;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.JsonUtils;

import static org.assertj.core.api.Assertions.assertThat;

public class OpenSearchQueriesTest extends JsonCQLTester
{
    private String index;

    private void createProducts()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, embedding vector<float, 4>)");
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = " +
                            "{'text_paths': 'title,summary,brand,tags,meta.note,variants.note,reviews.text'}");
        createIndex("CREATE CUSTOM INDEX ON %s (embedding) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
    }

    private JsonNode loadOpenSearchFixture() throws Exception
    {
        JsonNode fixture = JsonUtils.JSON_OBJECT_MAPPER.readTree(Files.readAllBytes(Paths.get("test/data/opensearch-3.10.1.json")));
        fixture.get("documents").fields().forEachRemaining(entry -> {
            ObjectNode document = (ObjectNode) entry.getValue().deepCopy();
            JsonNode embedding = document.remove("embedding");
            Vector<Float> vector = embedding == null ? null : new Vector<>(JsonUtils.JSON_OBJECT_MAPPER.convertValue(embedding, Float[].class));
            execute("INSERT INTO %s (id, doc, embedding) VALUES (?, ?, ?)", entry.getKey(), document.toString(), vector);
        });
        return fixture;
    }

    /** One shard in OpenSearch 3.10.1. Ranked orders are compared only for clear scores in the same order in 2.19.9. */
    @Test
    public void testOpenSearch() throws Throwable
    {
        createProducts();
        JsonNode fixture = loadOpenSearchFixture();
        beforeAndAfterFlush(() -> {
            List<String> failures = new ArrayList<>();
            int i = 0;
            for (JsonNode test : fixture.get("cases"))
            {
                try
                {
                    check(test, i++ % 13 == 0);
                }
                catch (AssertionError | RuntimeException e)
                {
                    failures.add(test.get("body") + " " + e);
                }
            }
            assertThat(failures).isEmpty();
        });
    }

    private void check(JsonNode test, boolean page)
    {
        String body = test.get("body").toString();
        boolean vector = body.contains("\"knn\"");
        String where = " FROM %s WHERE expr(" + index + ", ?)";
        String query = "SELECT id" + where + (vector ? " LIMIT 3" : " LIMIT 100");
        if (test.has("error"))
        {
            assertInvalidMessage(test.get("error").asText(), query, body);
            return;
        }

        List<String> ids = new ArrayList<>();
        for (Row row : executeNetWithPaging(query, page && !vector ? 1 : 100, body))
            ids.add(row.getString("id"));
        String[] expected = JsonUtils.JSON_OBJECT_MAPPER.convertValue(test.get("ids"), String[].class);
        if (test.has("tied"))
            Collections.sort(ids.subList(0, test.get("tied").asInt()));
        if (test.path("ordered").asBoolean())
            assertThat(ids).containsExactly(expected);
        else
            assertThat(ids).containsExactlyInAnyOrder(expected);
        if (vector)
            assertInvalidMessage("count(*) is not supported with knn", "SELECT count(*)" + where, body);
        else
            assertThat(executeNet("SELECT count(*)" + where, body).one().getLong(0)).isEqualTo(ids.size());
    }

    @Test
    public void testBesidePaths() throws Throwable
    {
        createProducts();
        execute("INSERT INTO %s (id, doc) VALUES ('a', '{\"title\":\"River Walk\",\"price\":2}')");
        execute("INSERT INTO %s (id, doc) VALUES ('b', '{\"title\":\"River\",\"price\":1}')");
        execute("INSERT INTO %s (id, doc) VALUES ('c', '{\"title\":\"Walk\",\"price\":3}')");
        String where = " FROM %s WHERE expr(" + index + ", ?)";
        String select = "SELECT id" + where;
        String match = "{\"query\":{\"match\":{\"title\":\"river\"}}}";
        String phrase = "{\"query\":{\"match_phrase\":{\"title\":\"river walk\"}}}";
        String should = "{\"query\":{\"bool\":{\"should\":{\"match_phrase\":{\"title\":\"river walk\"}}}}}";
        assertThat(execute("SELECT score() AS s" + where + " LIMIT 10", should).one().getFloat("s")).isPositive();
        assertRows(execute(select + " AND doc.price > 1 LIMIT 10", match), row("a"));
        assertRows(execute(select + " ORDER BY doc.price", match), row("b"), row("a"));
        assertRows(execute(select + " ORDER BY doc.price", phrase), row("a"));
        assertRows(execute(select + " AND id IN ('a', 'b', 'c') ORDER BY id DESC", match), row("b"), row("a"));
        assertRows(execute("SELECT count(*)" + where, phrase), row(1L));
        // a long word has no typing errors
        String longWord = "a".repeat(65);
        execute("INSERT INTO %s (id, doc) VALUES ('long', ?)", "{\"title\":\"" + longWord + "\",\"code\":\"" + longWord + "\"}");
        for (String clause : List.of("{\"match\":{\"title\":{\"query\":\"%s\",\"fuzziness\":\"AUTO\"}}}", "{\"fuzzy\":{\"title\":\"%s\"}}", "{\"fuzzy\":{\"code\":\"%s\"}}"))
        {
            String body = "{\"query\":{\"bool\":{\"filter\":" + clause + "}}}";
            assertRows(execute(select, String.format(body, longWord)), row("long"));
            assertRows(execute(select, String.format(body, longWord.substring(1) + "b")));
        }
        execute("DELETE FROM %s WHERE id = 'long'");
        assertRows(execute(select + " ORDER BY doc.price", "{\"query\":{\"match\":{\"title\":\"river\"}},\"sort\":[]}"), row("b"), row("a"));
        for (String sort : List.of("\"price\"", "\"_score\""))
            assertInvalidMessage("two orders", select + " ORDER BY doc.price", "{\"sort\":[" + sort + "]}");
        String range = "{\"range\":{\"price\":{\"gte\":1,\"lt\":3}}}";
        String many = "{\"query\":{\"bool\":{\"filter\":[" + String.join(",", Collections.nCopies(63, range)) + "]}}}";
        assertRowsIgnoringOrder(execute(select, many), row("a"), row("b"));
        assertInvalidMessage("64 clauses", select + " AND doc.price = 1", many);
        String knn = "{\"query\":{\"knn\":{\"embedding\":{\"vector\":[1,0,0,0],\"k\":2}}}}";
        assertInvalidMessage("LIMIT", select + " LIMIT ?", knn, 3);
        assertInvalidMessage("LIMIT", select, knn);
        assertInvalidMessage("can't be used with FACET", "SELECT FACET(id)" + where, knn);
        assertInvalidMessage("can't be used with FACET", select + " LIMIT 1 FACET BY id", knn);
        assertInvalidMessage("knn.filter", select + " AND doc.price = 2 LIMIT 1", knn);
        assertInvalidMessage("knn.filter", select + " LIMIT 1", "{\"query\":{\"bool\":{\"should\":{\"knn\":{\"embedding\":{\"vector\":[1,2,3,4],\"k\":2}}}," +
                                                               "\"must_not\":{\"term\":{\"price\":1}}}}}");
        assertInvalidMessage("vector column", select + " LIMIT 2", knn.replace("embedding", "other"));
    }

    /**
     * The fields go through objects, arrays of objects and arrays of arrays, of which a table has only some at each place. What matches is known from the documents alone.
     */
    @Test
    public void testRandomShapes() throws Throwable
    {
        for (int seed = 0; seed < 40; seed++)
        {
            Random random = new Random(seed);
            createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
            index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = " +
                                "{'text_paths': 'a.t, a.u, a.b.t, a.b.u, a.b.c.t, a.b.c.u, a.b.c.d.t, a.b.c.d.u'" + (seed % 2 == 0 ? "" : ", 'pattern_paths': 'a.s, a.b.s, a.b.c.s, a.b.c.d.s'") + '}');
            JsonIndex json = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index);
            int[] shapes = { 1 + random.nextInt(7), 1 + random.nextInt(7), 1 + random.nextInt(7), 1 + random.nextInt(7) };
            Map<String, String> documents = new LinkedHashMap<>();
            for (int phase = 0; phase < 3; phase++)
            {
                for (int i = 0; phase < 2 && i < 25; i++)
                {
                    String id = "k" + random.nextInt(60);
                    String document = '{' + (random.nextInt(8) == 0 ? "" : "\"a\": " + container(random, shapes, 0)) + '}';
                    execute("INSERT INTO %s (id, doc) VALUES (?, ?)", id, document);
                    documents.put(id, document);
                }
                for (int i = 0; i < 40; i++)
                {
                    String body = "{\"query\": {\"bool\": {\"" + (random.nextBoolean() ? "filter" : "must_not") + "\": " + clause(random, List.of(), 3) + "}}}";
                    String where = random.nextInt(4) == 0 ? wordsOfElements(random) : "expr(" + index + ", '" + body + "')";
                    String message = "seed " + seed + ", phase " + phase + ", " + where;
                    ByteBuffer translated = AbstractJsonIndex.expression(parseReadCommand("SELECT id FROM %s WHERE " + where)).getValue();
                    QueryExpression expression = QueryExpressionParser.parseStatement(translated, 100, json.textPaths());
                    JsonMatcher matcher = new JsonMatcher(new IdConditions(expression, new IdType(UTF8Type.instance, 100)), json.textPaths().forQuery(expression));
                    List<String> expected = new ArrayList<>();
                    documents.forEach((id, document) -> {
                        if (matcher.matches(ByteBufferUtil.bytes(id), ByteBufferUtil.bytes(document)))
                            expected.add(id);
                    });
                    List<String> found = new ArrayList<>();
                    for (UntypedResultSet.Row row : execute("SELECT id FROM %s WHERE " + where))
                        found.add(row.getString("id"));
                    assertThat(found).as(message).containsExactlyInAnyOrderElementsOf(expected);
                    assertRows(execute("SELECT count(*) FROM %s WHERE " + where), row((long) expected.size()));
                }
                flush();
            }
        }
    }

    private static String wordsOfElements(Random random)
    {
        String array = either(random, "doc.a", "doc.a.b", "doc.a[*].b", "doc.a[*][*].b", "doc.a[0].b", "doc.a.b[*].c");
        String words = " : '" + either(random, "red", "shoe", "red shoe", "hat", "\"red shoe\"") + '\'';
        String condition = either(random, array + "[*].t" + words, array + "[*][*].t" + words, array + ".t[*]" + words, array + "[*].u[*]" + words, array + ".u[*][*]" + words,
                                  array + " CONTAINS (t : 'red' AND u : 'shoe')", array + " CONTAINS (t" + words + " OR n = 1)", array + " CONTAINS (t" + words + " AND NOT (u : 'hat'))");
        return random.nextBoolean() ? condition : "NOT (" + condition + ')';
    }

    private static final String[] SHAPE_NAMES = { "a", "b", "c", "d" };

    /**
     * @param shapes a bit for each kind of container that the documents have at a level
     */
    private static String container(Random random, int[] shapes, int level)
    {
        int kind;
        do
        {
            kind = random.nextInt(3);
        } while ((shapes[level] & 1 << kind) == 0);
        if (kind == 0)
            return object(random, shapes, level);
        List<String> elements = new ArrayList<>();
        for (int i = random.nextInt(4); i > 0; i--)
        {
            String object = object(random, shapes, level);
            elements.add(kind == 1 ? object : '[' + object + ']');
        }
        return elements.toString();
    }

    private static String object(Random random, int[] shapes, int level)
    {
        List<String> members = new ArrayList<>();
        if (random.nextInt(3) > 0)
            members.add("\"n\": " + either(random, "0", "1", "2", "null", "[0, 2]", "[[1]]"));
        if (random.nextInt(3) > 0)
            members.add("\"s\": " + either(random, "\"sale\"", "\"salt\"", "\"old\"", "[\"sale\", \"new\"]", "[[\"sale\"]]"));
        if (random.nextInt(3) > 0)
            members.add("\"t\": " + either(random, "\"red\"", "\"red shoe\"", "\"blue\"", "[[\"red shoe\"]]", "[\"red\", [\"shoe\"]]"));
        if (random.nextInt(3) > 0)
            members.add("\"u\": " + either(random, "\"shoe\"", "\"red hat\"", "[\"shoe\", \"hat\"]", "[[\"shoe\"], \"red\"]"));
        if (level < 3 && random.nextInt(4) > 0)
            members.add('"' + SHAPE_NAMES[level + 1] + "\": " + container(random, shapes, level + 1));
        return '{' + String.join(", ", members) + '}';
    }

    private static String either(Random random, String... all)
    {
        return all[random.nextInt(all.length)];
    }

    /**
     * @param nested the path of the nested query that the clause is in
     */
    private static String clause(Random random, List<String> nested, int depth)
    {
        int kind = depth == 0 ? 9 : random.nextInt(10);
        if (kind < 2)
            return "{\"bool\": {\"must_not\": " + clause(random, nested, depth - 1) + "}}";
        if (kind < 5)
            return "{\"bool\": {\"" + either(random, "filter", "filter", "should", "must_not") + "\": [" + clause(random, nested, depth - 1) + ", " + clause(random, nested, depth - 1) + "]}}";
        long names = nested.stream().filter(name -> !name.equals("0")).count();
        if (kind < 8 && names < SHAPE_NAMES.length)
        {
            boolean isOfTwoWords = !nested.contains("0") && random.nextInt(3) == 0;
            List<String> path = path(random, nested, isOfTwoWords);
            String field = "{\"match\": {\"" + String.join(".", path);
            String query = isOfTwoWords ? "{\"bool\": {\"filter\": [" + field + ".t\": \"red\"}}, " + field + ".u\": \"shoe\"}}]}}" : clause(random, path, depth - 1);
            return "{\"nested\": {\"path\": \"" + String.join(".", path) + "\", \"query\": " + query + "}}";
        }
        // the words of a text path have no positions in arrays
        boolean canHaveWords = !nested.contains("0");
        boolean isOfWords = canHaveWords && random.nextInt(3) == 0;
        List<String> path = names == SHAPE_NAMES.length || !nested.isEmpty() && random.nextBoolean() ? nested : path(random, nested, isOfWords);
        String field = '"' + String.join(".", path) + '.';
        if (isOfWords)
            return "{\"" + either(random, "match", "match_phrase") + "\": {" + field + either(random, "t", "u") + "\": \"" + either(random, "red", "shoe", "red shoe", "hat") + "\"}}";
        switch (random.nextInt(9))
        {
            case 0:
                return "{\"exists\": {\"field\": " + field + either(random, "n", "s", "b") + "\"}}";
            case 1:
                return "{\"wildcard\": {" + field + "s\": \"" + either(random, "sale", "sal*", "*al*", "old") + "\"}}";
            case 2:
                return "{\"regexp\": {" + field + "s\": \"" + either(random, "sale", "sal.", "o.*") + "\"}}";
            case 3:
                return "{\"terms\": {" + field + "s\": [\"sale\", \"new\"]}}";
            case 4:
                return "{\"range\": {" + field + "n\": {" + either(random, "\"gte\": 1", "\"gte\": 1, \"lt\": 2", "\"lt\": 1") + "}}}";
            case 5:
                return "{\"term\": {" + field + "s\": \"" + either(random, "sale", "old") + "\"}}";
            default:
                return "{\"term\": {" + field + "n\": " + random.nextInt(3) + "}}";
        }
    }

    /**
     * @return a longer path, sometimes with a position in an array
     */
    private static List<String> path(Random random, List<String> outer, boolean isOfWords)
    {
        List<String> path = new ArrayList<>(outer);
        int names = (int) outer.stream().filter(name -> !name.equals("0")).count();
        int end = names + 1 + random.nextInt(SHAPE_NAMES.length - names);
        for (int i = names; i < end; i++)
        {
            path.add(SHAPE_NAMES[i]);
            if (!isOfWords && random.nextInt(8) == 0)
                path.add("0");
        }
        return path;
    }

    /**
     * Each name can stand for an object or an array, so there are more ways than can be looked up.
     */
    @Test
    public void testFieldsWithManyNames() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "'");
        String where = " FROM %s WHERE expr(" + index + ", ?)";
        String moreNames = "{\"query\": {\"bool\": {\"filter\": {\"term\": {\"" + "x.".repeat(40) + "n\": 1}}}}}";
        assertRows(execute("SELECT count(*)" + where, moreNames), row(0L));
        // each name is an object in some documents and an array in others, in every combination
        for (int names : new int[]{ 2, 3, 4, 7 })
        {
            execute("TRUNCATE %s");
            for (int kinds = 0; kinds < 1 << names; kinds++)
            {
                for (int n = 1; n <= 2; n++)
                {
                    String document = "{\"n\": " + n + '}';
                    for (int i = 0; i < names; i++)
                        document = "{\"x\": " + ((kinds >> i & 1) == 0 ? document : "[{}, " + document + ']') + '}';
                    execute("INSERT INTO %s (id, doc) VALUES (?, ?)", n + "/" + kinds, document.substring(0, document.length() - 1) + ", \"order\": " + kinds + '}');
                }
            }
            String field = "x.".repeat(names) + 'n';
            String term = "{\"term\": {\"" + field + "\": 1}}";
            String nested = "{\"nested\": {\"path\": \"" + field.substring(0, field.length() - 2) + "\", \"query\": ";
            long half = 1 << names;
            // those whose last name is an array also have an empty object
            Map<String, Long> expected = Map.of(term, half, nested + term + "}}", half, nested + "{\"match_all\": {}}}}", 2 * half, nested + "{\"bool\": {\"must_not\": {\"term\": {\"" + field + "\": 2}}}}}}", half + half / 2);
            beforeAndAfterFlush(() -> expected.forEach((clause, rows) -> {
                for (boolean isNegated : new boolean[]{ false, true })
                {
                    String body = "{\"query\": {\"bool\": {\"" + (isNegated ? "must_not" : "filter") + "\": " + clause + "}}";
                    long found = isNegated ? 2 * half - rows : rows;
                    String message = names + " names, " + body;
                    assertThat(execute("SELECT id" + where, body + '}').size()).as(message).isEqualTo((int) found);
                    assertThat(execute("SELECT id" + where + " LIMIT 1000", body + ", \"sort\": [{\"order\": \"asc\"}]}").size()).as(message + ", sorted").isEqualTo((int) found);
                    assertThat(execute("SELECT count(*)" + where, body + '}').one().getLong("count")).as(message).isEqualTo(found);
                }
            }));
        }
    }

    /**
     * Rows, counts and filters agree on the words that each path needs while somebody types the last one.
     */
    @Test
    public void testWordsOfEachPathWhileTyping() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        String typing = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = " +
                                    "{'text_paths': 'title, body, name, note', 'index_analyzer.title': 'whitespace', 'index_analyzer.body': 'whitespace', " +
                                    "'typing_paths': 'title', 'index_analyzer.name': 'english', 'index_analyzer.note': 'standard'}");
        String insert = "INSERT INTO %s (id, doc) VALUES (?, ?)";
        execute(insert, "twice", "{\"title\": \"foo foo berry\"}");
        execute(insert, "body", "{\"body\": \"foo foo-b\"}");
        execute(insert, "stop", "{\"name\": \"blue catalog\"}");
        execute(insert, "note", "{\"note\": \"blue catalog\"}");
        String where = " FROM %s WHERE expr(" + typing + ", ?)";
        beforeAndAfterFlush(() -> {
            for (String type : List.of("best_fields", "most_fields"))
            {
                String options = " WITH bm25_options = {'type': '" + type + "', 'prefix': 'true', 'minimum_should_match': '";
                for (String count : List.of("id", "count(*)"))
                {
                    boolean isCount = count.equals("count(*)");
                    // the last word of the title is "b", in a field of its own
                    assertRows(execute("SELECT " + count + " FROM %s ORDER BY (doc.title, doc.body) BM25 OF 'foo foo-b' LIMIT 10" + options + "3'}"), isCount ? row(1L) : row("twice"));
                    // the name leaves "the" out, so its last word is "cat"
                    assertRows(execute("SELECT " + count + " FROM %s ORDER BY (doc.name, doc.note) BM25 OF 'blue cat the' LIMIT 10" + options + "2'}"), isCount ? row(1L) : row("stop"));
                }
            }
            String match = "{\"multi_match\":{\"query\":\"foo foo-b\",\"type\":\"bool_prefix\",\"fields\":[\"title\",\"body\"],\"minimum_should_match\":";
            assertRows(execute("SELECT id" + where + " LIMIT 10", "{\"query\":" + match + "3}}}"), row("twice"));
            assertRowsIgnoringOrder(execute("SELECT id" + where, "{\"query\":{\"bool\":{\"must_not\":" + match + "3}}}}}"), row("body"), row("stop"), row("note"));
            // no path has so many words
            assertEmpty(execute("SELECT id" + where + " LIMIT 10", "{\"query\":" + match + "4}}}"));
            assertRows(execute("SELECT count(*)" + where, "{\"query\":{\"bool\":{\"must_not\":" + match + "4}}}}}"), row(4L));
        });
    }

    /**
     * Without a second path that matches, the score doesn't depend on tie_breaker.
     */
    @Test
    public void testTieBreakerWithOneMatchingPath() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, body'}");
        execute("INSERT INTO %s (id, doc) VALUES ('body', '{\"title\": \"beta\", \"body\": \"alpha alpha alpha alpha alpha alpha\"}')");
        execute("INSERT INTO %s (id, doc) VALUES ('title', '{\"title\": \"alpha beta\", \"body\": \"beta gamma delta\"}')");
        beforeAndAfterFlush(() -> {
            for (String id : List.of("body", "title"))
            {
                Set<Float> scores = new HashSet<>();
                for (String share : List.of("0", "0.3", "0.7", "1"))
                    for (UntypedResultSet.Row row : execute("SELECT id, score() AS s FROM %s ORDER BY (doc.title^3, doc.body^1.5) BM25 OF 'alpha' LIMIT 2 WITH bm25_options = {'type': 'best_fields', 'tie_breaker': '" + share + "'}"))
                        if (row.getString("id").equals(id))
                            scores.add(row.getFloat("s"));
                assertThat(scores).as(id).hasSize(1);
            }
        });
    }

    @Test
    public void testDifferentAnalyzers() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        String mixed = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = " +
                                   "{'text_paths': 'title, summary', 'index_analyzer.title': 'english', 'index_analyzer.summary': 'standard'}");
        execute("INSERT INTO %s (id, doc) VALUES ('both', '{\"title\":\"river\",\"summary\":\"the river\"}')");
        execute("INSERT INTO %s (id, doc) VALUES ('title', '{\"title\":\"river\",\"summary\":\"the\"}')");
        execute("INSERT INTO %s (id, doc) VALUES ('summary', '{\"title\":\"blue\",\"summary\":\"the river\"}')");
        execute("INSERT INTO %s (id, doc) VALUES ('miss', '{\"title\":\"blue\",\"summary\":\"river\"}')");
        execute("INSERT INTO %s (id, doc) VALUES ('onlySummaryRiver', '{\"title\":\"green\",\"summary\":\"river\"}')");
        String where = " FROM %s WHERE expr(" + mixed + ", ?)";
        beforeAndAfterFlush(() -> {
            for (String type : List.of("best_fields", "most_fields", "bool_prefix"))
            {
                String ranked = "{\"query\":{\"multi_match\":{\"query\":\"the river\",\"fields\":[\"title\",\"summary\"],\"type\":\"" + type + "\",\"operator\":\"and\"}}}";
                String filtered = "{\"query\":{\"bool\":{\"filter\":[{\"multi_match\":{\"query\":\"the river\",\"fields\":[\"title\",\"summary\"],\"type\":\"" + type + "\",\"operator\":\"and\"}}]}}}";
                for (String body : List.of(ranked, filtered))
                {
                    assertRowsIgnoringOrder(execute("SELECT id" + where + " LIMIT 10", body), row("both"), row("title"), row("summary"));
                    assertRows(execute("SELECT count(*)" + where, body), row(3L));
                }
                if (!type.equals("best_fields"))
                    assertThat(execute("SELECT id" + where + " LIMIT 1", ranked).one().getString("id")).isEqualTo("both");
            }
            String pct = "{\"query\":{\"multi_match\":{\"query\":\"the river blue\",\"fields\":[\"title\",\"summary\"],\"type\":\"most_fields\",\"minimum_should_match\":\"75%\"}}}";
            assertRowsIgnoringOrder(execute("SELECT id" + where + " LIMIT 10", pct), row("both"), row("title"), row("summary"), row("miss"));
            assertRows(execute("SELECT count(*)" + where, pct), row(4L));
            // title (english) has only one word for "the river", so minimum_should_match 2 matches only summary
            String minTwo = "{\"query\":{\"multi_match\":{\"query\":\"the river\",\"fields\":[\"title\",\"summary\"],\"type\":\"most_fields\",\"minimum_should_match\":2}}}";
            assertRowsIgnoringOrder(execute("SELECT id" + where + " LIMIT 10", minTwo), row("both"), row("summary"));
            assertRows(execute("SELECT count(*)" + where, minTwo), row(2L));
            // negative minima apply to each path's own word count: title needs 1 of 2, summary needs 2 of 3
            for (String type : List.of("best_fields", "most_fields"))
            {
                for (String minimum : List.of("-1", "\"-50%\""))
                {
                    String clause = "{\"multi_match\":{\"query\":\"the river blue\",\"fields\":[\"title\",\"summary\"],\"type\":\"" + type + "\",\"minimum_should_match\":" + minimum + "}}";
                    for (String body : List.of("{\"query\":" + clause + "}", "{\"query\":{\"bool\":{\"filter\":[" + clause + "]}}}"))
                    {
                        assertRowsIgnoringOrder(execute("SELECT id" + where + " LIMIT 10", body), row("both"), row("title"), row("summary"), row("miss"));
                        assertRows(execute("SELECT count(*)" + where, body), row(4L));
                    }
                }
            }
        });
    }

    @Test
    public void testTypedPrefixAndFilterLimits() throws Throwable
    {
        // whitespace paths where only title has a typing field: "foo-b" is two words in title and one in body
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        String typed = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = " +
                                   "{'text_paths': 'title, body', 'index_analyzer': 'whitespace', 'typing_paths': 'title'}");
        execute("INSERT INTO %s (id, doc) VALUES ('titleBoth', '{\"title\":\"foo berry\"}')");
        execute("INSERT INTO %s (id, doc) VALUES ('titleOne', '{\"title\":\"foo\"}')");
        execute("INSERT INTO %s (id, doc) VALUES ('bodyJoined', '{\"body\":\"foo-berry\"}')");
        String where = " FROM %s WHERE expr(" + typed + ", ?)";
        beforeAndAfterFlush(() -> {
            String minTwo = "{\"multi_match\":{\"type\":\"bool_prefix\",\"fields\":[\"title\",\"body\"],\"query\":\"foo-b\",\"minimum_should_match\":2}}";
            for (String body : List.of("{\"query\":" + minTwo + "}", "{\"query\":{\"bool\":{\"filter\":[" + minTwo + "]}}}"))
            {
                assertRowsIgnoringOrder(execute("SELECT id" + where + " LIMIT 10", body), row("titleBoth"));
                assertRows(execute("SELECT count(*)" + where, body), row(1L));
            }
            String allPct = "{\"multi_match\":{\"type\":\"bool_prefix\",\"fields\":[\"title\",\"body\"],\"query\":\"foo-b\",\"minimum_should_match\":\"100%\"}}";
            for (String body : List.of("{\"query\":" + allPct + "}", "{\"query\":{\"bool\":{\"filter\":[" + allPct + "]}}}"))
            {
                assertRowsIgnoringOrder(execute("SELECT id" + where + " LIMIT 10", body), row("titleBoth"), row("bodyJoined"));
                assertRows(execute("SELECT count(*)" + where, body), row(2L));
            }
        });

        // english title with a typing field keeps a trailing stop word as a prefix, agreeing with standard summary
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        String stop = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = " +
                                  "{'text_paths': 'title, summary', 'index_analyzer.title': 'english', 'index_analyzer.summary': 'standard', 'typing_paths': 'title'}");
        execute("INSERT INTO %s (id, doc) VALUES ('t', '{\"title\":\"red apple\"}')");
        execute("INSERT INTO %s (id, doc) VALUES ('s', '{\"summary\":\"red apple\"}')");
        execute("INSERT INTO %s (id, doc) VALUES ('no', '{\"title\":\"red\"}')");
        String whereStop = " FROM %s WHERE expr(" + stop + ", ?)";
        beforeAndAfterFlush(() -> {
            String clause = "{\"multi_match\":{\"type\":\"bool_prefix\",\"fields\":[\"title\",\"summary\"],\"query\":\"red a\",\"operator\":\"and\"}}";
            for (String body : List.of("{\"query\":" + clause + "}", "{\"query\":{\"bool\":{\"filter\":[" + clause + "]}}}"))
            {
                assertRowsIgnoringOrder(execute("SELECT id" + whereStop + " LIMIT 10", body), row("t"), row("s"));
                assertRows(execute("SELECT count(*)" + whereStop, body), row(2L));
            }
        });

        // disjoint tokenizers with 257 words each stay within 512 words per path as filter and count(*)
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        String split = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = " +
                                   "{'text_paths': 'letters, digits', " +
                                   "'index_analyzer.letters': '{\"tokenizer\":{\"name\":\"simplePattern\",\"args\":{\"pattern\":\"[a-z]+\"}}}', " +
                                   "'index_analyzer.digits': '{\"tokenizer\":{\"name\":\"simplePattern\",\"args\":{\"pattern\":\"[0-9]+\"}}}'}");
        execute("INSERT INTO %s (id, doc) VALUES ('hit', '{\"letters\":\"a\",\"digits\":\"1\"}')");
        String whereSplit = " FROM %s WHERE expr(" + split + ", ?)";
        String disjoint = "{\"multi_match\":{\"type\":\"most_fields\",\"fields\":[\"letters\",\"digits\"],\"query\":\"" + "a 1 ".repeat(257).trim() + "\"}}";
        for (String body : List.of("{\"query\":" + disjoint + "}", "{\"query\":{\"bool\":{\"filter\":[" + disjoint + "]}}}"))
        {
            assertRowsIgnoringOrder(execute("SELECT id" + whereSplit + " LIMIT 10", body), row("hit"));
            assertRows(execute("SELECT count(*)" + whereSplit, body), row(1L));
        }

        // 16 paths with a large query keep one copy of the text in filter and count(*)
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        List<String> fields = new ArrayList<>(16);
        for (int i = 0; i < 16; i++)
            fields.add("p" + i);
        String sixteen = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = " +
                                     "{'text_paths': '" + String.join(", ", fields) + "'}");
        String word = "x".repeat(44);
        String longText = String.join(" ", Collections.nCopies(100, word));
        execute("INSERT INTO %s (id, doc) VALUES ('hit', ?)", "{\"p0\":\"" + word + "\"}");
        String whereSixteen = " FROM %s WHERE expr(" + sixteen + ", ?)";
        String manyPaths = "{\"multi_match\":{\"type\":\"most_fields\",\"operator\":\"and\",\"fields\":[\"" + String.join("\",\"", fields) + "\"],\"query\":\"" + longText + "\"}}";
        for (String body : List.of("{\"query\":" + manyPaths + "}", "{\"query\":{\"bool\":{\"filter\":[" + manyPaths + "]}}}"))
        {
            assertRowsIgnoringOrder(execute("SELECT id" + whereSixteen + " LIMIT 10", body), row("hit"));
            assertRows(execute("SELECT count(*)" + whereSixteen, body), row(1L));
        }
    }

    @Test
    public void testTieBreakerScores() throws Throwable
    {
        createProducts();
        loadOpenSearchFixture();
        String where = " FROM %s WHERE expr(" + index + ", ?)";
        beforeAndAfterFlush(() -> {
            // best_fields and most_fields share the same score formula best + tie_breaker * (sum - best)
            String bf0 = "{\"query\":{\"multi_match\":{\"query\":\"alpha beta\",\"fields\":[\"title\",\"summary\"],\"type\":\"best_fields\",\"tie_breaker\":0.0}}}";
            String bf3 = "{\"query\":{\"multi_match\":{\"query\":\"alpha beta\",\"fields\":[\"title\",\"summary\"],\"type\":\"best_fields\",\"tie_breaker\":0.3}}}";
            String mf0 = "{\"query\":{\"multi_match\":{\"query\":\"alpha beta\",\"fields\":[\"title\",\"summary\"],\"type\":\"most_fields\",\"tie_breaker\":0.0}}}";
            String mf1 = "{\"query\":{\"multi_match\":{\"query\":\"alpha beta\",\"fields\":[\"title\",\"summary\"],\"type\":\"most_fields\",\"tie_breaker\":1.0}}}";
            assertRows(execute("SELECT id" + where + " LIMIT 10", bf0), row("p27"), row("p28"), row("p29"), row("p26"));
            assertRows(execute("SELECT id" + where + " LIMIT 10", mf0), row("p27"), row("p28"), row("p29"), row("p26"));
            assertRows(execute("SELECT id" + where + " LIMIT 10", bf3), row("p27"), row("p26"), row("p28"), row("p29"));
            assertRows(execute("SELECT id" + where + " LIMIT 10", mf1), row("p27"), row("p26"), row("p28"), row("p29"));
            float s0 = execute("SELECT score() AS s" + where + " LIMIT 1", bf0).one().getFloat("s");
            float s3 = execute("SELECT score() AS s" + where + " LIMIT 1", bf3).one().getFloat("s");
            float s1 = execute("SELECT score() AS s" + where + " LIMIT 1", mf1).one().getFloat("s");
            assertThat(execute("SELECT score() AS s" + where + " LIMIT 1", mf0).one().getFloat("s")).isEqualTo(s0);
            assertThat(s3).isGreaterThan(s0).isLessThan(s1);

            // bool_prefix with tie_breaker 0 drops the second path's share on p27 and p26
            String bp0 = "{\"query\":{\"multi_match\":{\"query\":\"alpha be\",\"fields\":[\"title\",\"summary\"],\"type\":\"bool_prefix\",\"tie_breaker\":0.0}}}";
            String bp3 = "{\"query\":{\"multi_match\":{\"query\":\"alpha be\",\"fields\":[\"title\",\"summary\"],\"type\":\"bool_prefix\",\"tie_breaker\":0.3}}}";
            String bp1 = "{\"query\":{\"multi_match\":{\"query\":\"alpha be\",\"fields\":[\"title\",\"summary\"],\"type\":\"bool_prefix\",\"tie_breaker\":1.0}}}";
            assertRows(execute("SELECT id" + where + " LIMIT 10", bp1), row("p27"), row("p26"), row("p28"), row("p29"));
            float b0 = execute("SELECT score() AS s" + where + " LIMIT 1", bp0).one().getFloat("s");
            float b3 = execute("SELECT score() AS s" + where + " LIMIT 1", bp3).one().getFloat("s");
            float b1 = execute("SELECT score() AS s" + where + " LIMIT 1", bp1).one().getFloat("s");
            assertThat(b3).isGreaterThan(b0).isLessThan(b1);

            // with operator and or minimum_should_match 2, only qualifying fields add a share
            for (String extra : List.of("\"query\":\"alpha beta\",\"operator\":\"and\"", "\"query\":\"alpha beta gamma\",\"minimum_should_match\":2"))
            {
                String q0 = "{\"query\":{\"multi_match\":{" + extra + ",\"fields\":[\"title\",\"summary\"],\"type\":\"best_fields\",\"tie_breaker\":0.0}}}";
                String q3 = "{\"query\":{\"multi_match\":{" + extra + ",\"fields\":[\"title\",\"summary\"],\"type\":\"best_fields\",\"tie_breaker\":0.3}}}";
                String q1 = "{\"query\":{\"multi_match\":{" + extra + ",\"fields\":[\"title\",\"summary\"],\"type\":\"most_fields\",\"tie_breaker\":1.0}}}";
                assertRows(execute("SELECT id" + where + " LIMIT 10", q3), row("p27"), row("p28"), row("p29"));
                assertRows(execute("SELECT count(*)" + where, q3), row(3L));
                Map<String, Float> r0 = new LinkedHashMap<>();
                Map<String, Float> r3 = new LinkedHashMap<>();
                Map<String, Float> r1 = new LinkedHashMap<>();
                execute("SELECT id, score() AS s" + where + " LIMIT 10", q0).forEach(r -> r0.put(r.getString("id"), r.getFloat("s")));
                execute("SELECT id, score() AS s" + where + " LIMIT 10", q3).forEach(r -> r3.put(r.getString("id"), r.getFloat("s")));
                execute("SELECT id, score() AS s" + where + " LIMIT 10", q1).forEach(r -> r1.put(r.getString("id"), r.getFloat("s")));
                assertThat(r3.get("p27")).isGreaterThan(r0.get("p27")).isLessThan(r1.get("p27"));
                assertThat(r3.get("p28")).isEqualTo(r0.get("p28")).isEqualTo(r1.get("p28")).isLessThan(r3.get("p27"));
                assertThat(r3.get("p29")).isEqualTo(r0.get("p29")).isEqualTo(r1.get("p29")).isLessThan(r3.get("p28"));
            }
        });
    }

    @Test
    public void testRankedPhrasesByPath() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = " +
                            "{'text_paths': 'title, body, attrs.*, all, other.*', 'index_analyzer.title': 'english', " +
                            "'sources.all': 'title, body', 'phrase_paths': 'title, body, attrs.*, all'}");
        execute("INSERT INTO %s (id, doc) VALUES ('a', '{\"title\":\"river river walk\",\"attrs\":{\"name\":\"river walk\"}}')");
        execute("INSERT INTO %s (id, doc) VALUES ('b', '{\"title\":\"river blue walk\",\"attrs\":{\"tag\":\"river walk\"}}')");
        execute("INSERT INTO %s (id, doc) VALUES ('c', '{\"body\":\"river of walk\"}')");
        execute("INSERT INTO %s (id, doc) VALUES ('d', '{\"title\":\"river\",\"body\":\"walk\"}')");
        String query = "SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 10";
        beforeAndAfterFlush(() -> {
            // English leaves a gap at "of". Both occurrences of "river" in a are close enough.
            String gap = "{\"query\":{\"match_phrase\":{\"title\":{\"query\":\"river of walk\",\"slop\":1}}}}";
            Iterator<UntypedResultSet.Row> scores = execute("SELECT id, score() AS s FROM %s WHERE expr(" + index + ", ?) LIMIT 10", gap).iterator();
            assertThat(scores.next().getFloat("s")).isGreaterThan(scores.next().getFloat("s"));
            assertRows(execute(query, gap), row("a"), row("b"));
            String fields = "{\"query\":{\"multi_match\":{\"query\":\"river of walk\",\"type\":\"phrase\",\"fields\":[\"title\",\"body\"]}}}";
            assertRowsIgnoringOrder(execute(query, fields), row("a"), row("b"), row("c"));
            assertRows(execute(query, "{\"query\":{\"match_phrase\":{\"body\":\"of\"}}}"), row("c"));
            assertRows(execute(query, "{\"query\":{\"match_phrase\":{\"attrs.name\":\"river walk\"}}}"), row("a"));
            assertRows(execute(query, "{\"query\":{\"match_phrase\":{\"all\":\"river walk\"}}}"), row("a"));
            assertInvalidMessage("include 'other.*' in phrase_paths", query, "{\"query\":{\"match_phrase\":{\"other.name\":\"river walk\"}}}");
        });
    }

    /**
     * One occurrence of a word that the phrase has several times belongs to several matches.
     */
    @Test
    public void testRankedPhraseWithRepeatedWord() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title', 'index_analyzer.title': 'english'}");
        String insert = "INSERT INTO %s (id, doc) VALUES (?, ?)";
        for (int i = 0; i < 20; i++)
            execute(insert, "short" + i, "{\"title\": \"" + "river ".repeat(18) + "\"}");
        execute(insert, "long", "{\"title\": \"" + "river ".repeat(32) + "\"}");
        String phrase = "{\"query\":{\"match_phrase\":{\"title\":{\"query\":\"river of river of river of river of river of river\",\"slop\":3}}}}";
        beforeAndAfterFlush(() -> assertRows(execute("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 1", phrase), row("long")));
    }

    @Test
    public void testMalformedQueries()
    {
        createProducts();
        Random random = new Random(123);
        String[] kinds = { "bool", "term", "terms", "match", "wildcard", "multi_match", "knn", "geo_distance", "range", "match_phrase", "regexp" };
        String[] fields = { "title", "filter", "must", "query", "price", "embedding" };
        String[] values = { "null", "true", "42", "1e400", "[]", "{}", "\"a\"", "[null]", "{\"query\":[]}", "{\"value\":null}", "{\"value\":\"[\"}" };
        for (int i = 0; i < 200; i++)
        {
            String body = "{\"query\":{\"" + kinds[random.nextInt(kinds.length)] + "\":{\"" + fields[random.nextInt(fields.length)] + "\":" +
                          values[random.nextInt(values.length)] + "}}}";
            try
            {
                execute("SELECT id FROM %s WHERE expr(" + index + ", ?)", body);
            }
            catch (InvalidRequestException e)
            {
                assertThat(e.getMessage()).as(body).doesNotContain("$");
            }
        }
    }
}
