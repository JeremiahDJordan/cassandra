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
import java.util.Random;
import java.util.stream.Collectors;

import org.junit.Test;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.JsonTableModel.Row;
import org.apache.cassandra.index.json.JsonTextIndexTester;
import org.apache.cassandra.index.json.RandomTextTable;
import org.apache.cassandra.index.json.RandomTextTable.Query;
import org.apache.cassandra.index.json.TextModel;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * Tests {@code score()} in the selection of searches of a JSON index.
 */
public class JsonScoreTest extends JsonTextIndexTester
{
    private static final String NO_SCORE = "score() can only be selected in queries with ORDER BY ... BM25 OF or ORDER BY ... ANN OF, or with an expr() that orders the rows by a score";
    private static final String RED_SHOE = "{\"query\":{\"match\":{\"title\":\"red shoe\"}}}";

    @Override
    protected String indexClass()
    {
        return JsonIndex.class.getName();
    }

    private static String withScore(String query)
    {
        return query.replace("SELECT id, doc, note", "SELECT id, score()");
    }

    /**
     * @return the scores by the ids of the rows, in the order of the rows
     */
    private Map<String, Float> scores(String query, int pageSize)
    {
        Map<String, Float> scores = new LinkedHashMap<>();
        for (UntypedResultSet.Row row : searchRows(withScore(query), pageSize))
            assertThat(scores.put(row.getString("id"), row.getFloat("score()"))).as("the row is there once").isNull();
        return scores;
    }

    private void assertScores(String query, TextModel model, Map<String, Row> rows)
    {
        List<String> ids = executeSearch(query).stream().map(row -> row.getString("id")).collect(Collectors.toList());
        Map<String, Float> scores = scores(query, 5000);
        assertThat(scores.keySet()).as(query).containsExactlyElementsOf(ids);
        scores.forEach((id, score) -> assertThat((double) score).as("%s, %s", query, id).isCloseTo(model.score(rows.get(id)), within(1e-4)));
        Map<String, Float> ofPages = scores(query, 2);
        assertThat(new ArrayList<>(ofPages.entrySet())).as(query).isEqualTo(new ArrayList<>(scores.entrySet()));
    }

    @Test
    public void testRandomSearches()
    {
        for (long seed = 0; seed < 3; seed++)
        {
            createTableWithIndex(RandomTextTable.INDEX_OPTIONS);
            RandomTextTable writes = new RandomTextTable(new Random(seed), 40);
            JsonTableModel table = new JsonTableModel();
            for (int i = 0; i < 150; i++)
            {
                write(table, writes.write());
                if (i % 60 == 0)
                    flush();
            }
            Map<String, Row> rows = table.rows().stream().collect(Collectors.toMap(row -> row.id, row -> row));
            for (int i = 0; i < 60; i++)
            {
                Query query = writes.query();
                if (query.search == null)
                    continue;
                AbstractJsonIndex json = (AbstractJsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index);
                TextModel.Counts counts = TextModel.Counts.of(query.search, json, currentTableMetadata());
                assertScores(query.cql(index), new TextModel(query.search, counts, query.isInParts()), rows);
            }
        }
    }

    /**
     * With one member in each object its texts have the same lengths and words, whether the path is of all members or of this one.
     */
    @Test
    public void testMemberOfAnObject() throws Throwable
    {
        Random random = new Random(1);
        String[] words = { "red", "rad", "reed", "shoe", "shoes", "running", "runing", "\u6F22", "4410", "4411" };
        Map<String, String> documents = new LinkedHashMap<>();
        for (int i = 0; i < 60; i++)
        {
            StringBuilder text = new StringBuilder();
            for (int j = random.nextInt(8); j >= 0; j--)
                text.append(words[random.nextInt(words.length)]).append(' ');
            documents.put("k" + i, "{\"maker\": {\"long name\": \"" + text + "\"}}");
        }
        List<String> searches = new ArrayList<>();
        for (int i = 0; i < 60; i++)
        {
            int edits = random.nextInt(3);
            boolean isPrefix = random.nextBoolean();
            searches.add(new TextModel.Search(words[random.nextInt(words.length)] + (random.nextBoolean() ? " sho" : " " + words[random.nextInt(words.length)]), Map.of("maker.long name", 2.0),
                                              random.nextBoolean(), edits, random.nextInt(2), isPrefix, edits > 0 || isPrefix ? random.nextInt(3) : 0).sort());
        }

        List<List<Map<String, Float>>> all = new ArrayList<>();
        for (String path : new String[]{ "maker.long name", "maker.*" })
        {
            createTableWithIndex("{'text_paths': '" + path + "'}");
            documents.forEach((id, document) -> execute("INSERT INTO %s (id, doc) VALUES (?, ?)", id, document));
            beforeAndAfterFlush(() -> all.add(searches.stream().map(search -> scores(select("{\"sort\": " + search + '}', 100), 7)).collect(Collectors.toList())));
        }
        for (int i = 0; i < 2; i++)
        {
            assertThat(all.get(i)).anySatisfy(scores -> assertThat(scores).hasSizeGreaterThan(20));
            assertThat(all.get(i + 2)).isEqualTo(all.get(i));
        }
    }

    /**
     * The word that was meant is frequent in one member, and the misspelling rare in the other.
     */
    @Test
    public void testWordInSeveralMembers()
    {
        String search = "{\"sort\": {\"$search\": {\"query\": \"red\", \"path\": [\"attr.color\", \"attr.color2\"], \"fuzzy\": {\"maxEdits\": 1}}}}";
        for (String paths : new String[]{ "attr.color, attr.color2", "attr.*" })
        {
            createTableWithIndex("{'text_paths': '" + paths + "'}");
            for (int i = 0; i < 200; i++)
                execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"attr\": {\"color\": \"" + (i % 2 == 0 ? "red" : "blue") + "\"}}");
            execute("INSERT INTO %s (id, doc) VALUES ('other', '{\"attr\": {\"color2\": \"rad\"}}')");
            assertThat(new ArrayList<>(scores(select(search, 200), 200).keySet())).as(paths).hasSize(101).endsWith("other");
        }
    }

    /**
     * The rows that have only words that aren't among the best ones follow the others with an order of their own.
     */
    @Test
    public void testRowsOfOtherWords() throws Throwable
    {
        createTableWithIndex("{'text_paths': 'title'}");
        Map<String, Row> rows = new LinkedHashMap<>();
        for (int i = 0; i < 40; i++)
        {
            String word = i < 4 ? "zorba" : i < 8 ? "zorbb" : "zorb" + (char) ('a' + i % 26) + (i < 26 ? "" : "x");
            rows.put("k" + i, new Row("k" + i, "{\"title\": \"" + word + " x".repeat(i % 4) + "\"}", null));
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, rows.get("k" + i).doc);
        }
        beforeAndAfterFlush(() -> {
            for (TextModel.Search search : List.of(new TextModel.Search("zorb", Map.of("title", 1.0), false, 0, 0, true, 2),
                                                   new TextModel.Search("zorbq", Map.of("title", 1.0), false, 1, 0, false, 2)))
            {
                TextModel model = new TextModel(search, TextModel.Counts.of(search, rows.values()), true);
                String query = select("{\"sort\": " + search.sort() + '}', 100);
                assertScores(query, model, rows);
                // more than those with the two best words
                assertThat(scores(query, 2)).hasSizeGreaterThan(8);
            }
        });
    }

    @Test
    public void testNamedPartitions()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        Map<String, Row> rows = new LinkedHashMap<>();
        for (int i = 0; i < 12; i++)
        {
            Row row = new Row("k" + i, "{\"title\": \"shoe" + " box".repeat(i) + "\"}", null);
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", row.id, row.doc);
            if (i % 3 == 0)
                rows.put(row.id, row);
        }
        TextModel.Search search = new TextModel.Search("shoe box", Map.of("title", 1.0), false, 0, 0, false);
        String ids = rows.keySet().stream().map(id -> '\'' + id + '\'').collect(Collectors.joining(", "));
        String query = select("{\"sort\": " + search.sort() + '}', 10).replace("WHERE ", "WHERE id IN (" + ids + ") AND ");
        assertScores(query, new TextModel(search, TextModel.Counts.of(search, rows.values())), rows);
        assertThat(scores(query, 10)).hasSize(4);
    }

    @Test
    public void testSelections()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        execute("INSERT INTO %s (id, doc) VALUES ('a', '{\"title\": \"red shoe\"}')");
        execute("INSERT INTO %s (id, doc) VALUES ('b', '{\"title\": \"red red hat\"}')");
        String from = " FROM %s WHERE expr(" + index + ", ?) LIMIT 10";
        UntypedResultSet all = execute("SELECT *" + from, RED_SHOE);
        assertColumnNames(all, "id", "doc", "note");
        assertRows(all, row("a", "{\"title\": \"red shoe\"}", null), row("b", "{\"title\": \"red red hat\"}", null));
        assertColumnNames(execute("SELECT id" + from, RED_SHOE), "id");

        Map<String, Float> scores = scores(select("{\"sort\":{\"title\":\"red shoe\"}}", 10), 10);
        assertRows(execute("SELECT score() AS relevance, id, score() + score()" + from, RED_SHOE),
                   row(scores.get("a"), "a", 2 * scores.get("a")), row(scores.get("b"), "b", 2 * scores.get("b")));
    }

    @Test
    public void testNearestVectors() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, note text, embedding vector<float, 2>)");
        createTextIndex("{'text_paths': 'title'}");
        createIndex("CREATE CUSTOM INDEX ON %s (embedding) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        for (int i = 0; i < 4; i++)
            execute("INSERT INTO %s (id, doc, embedding) VALUES (?, ?, ?)", "k" + i, "{\"n\": " + i % 2 + '}', vector(1f, (float) i));
        beforeAndAfterFlush(() -> {
            String ofExpression = "SELECT id, score() FROM %s WHERE expr(" + index + ", ?) LIMIT 3";
            assertRows(execute(ofExpression, "{\"sort\": {\"$vector\": [1, 0]}}"), row("k0", 1f), row("k1", 0.5f), row("k2", 0.2f));
            String ofStatement = "SELECT id, score() FROM %s WHERE expr(" + index + ", ?) ORDER BY embedding ANN OF [1, 0] LIMIT 3";
            assertRows(execute(ofStatement, "{\"filter\": {\"n\": 1}}"), row("k1", 0.5f), row("k3", 0.1f));
        });
    }

    @Test
    public void testNestedConditions() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, doc text, PRIMARY KEY ((a, b)))");
        createTextIndex("{'text_paths': 'title'}");
        execute("INSERT INTO %s (a, b, doc) VALUES (1, 2, '{\"title\": \"red shoe\"}')");
        String expr = "expr(" + index + ", '" + RED_SHOE + "')";
        Object[][] rows = getRows(execute("SELECT b, score() FROM %s WHERE a = 1 AND b = 2 AND " + expr + " LIMIT 10"));
        assertThat(rows).hasNumberOfRows(1);
        assertRows(execute("SELECT b, score() FROM %s WHERE a = 1 AND (b = 2 AND " + expr + ") LIMIT 10"), rows);
        assertRows(execute("SELECT b, score() FROM %s WHERE a = 1 AND (b = 2 AND (" + expr + ")) LIMIT 10"), rows);

        String either = " FROM %s WHERE a = 1 AND b = 2 AND (doc = 'x' OR " + expr + ") LIMIT 10 ALLOW FILTERING";
        assertInvalidThrow(InvalidRequestException.class, "SELECT b" + either);
        assertInvalidMessage(NO_SCORE, "SELECT b, score()" + either);
    }

    @Test
    public void testExpressionsWithoutAScore() throws Throwable
    {
        createTableWithIndex("{'text_paths': 'title'}");
        for (int rows = 0; rows < 2; rows++)
        {
            for (String expression : new String[]{ "{}", "{\"filter\": {\"title\": \"red shoe\"}}", "{\"sort\": {\"price\": 1}}" })
            {
                assertInvalidMessage(NO_SCORE, withScore(select(expression, 10)));
                assertInvalidMessage(NO_SCORE, "SELECT id, score() FROM %s WHERE expr(" + index + ", ?) LIMIT 10", expression);
            }
            execute("INSERT INTO %s (id, doc) VALUES ('a', '{\"title\": \"red shoe\", \"price\": 1}')");
        }
        assertInvalidMessage("score() is not supported with aggregate functions", "SELECT max(score()) FROM %s WHERE expr(" + index + ", ?) LIMIT 10", RED_SHOE);
    }
}
