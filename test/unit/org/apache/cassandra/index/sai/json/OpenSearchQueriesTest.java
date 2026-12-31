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

import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;

import com.datastax.driver.core.Row;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.Test;

import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.JsonCQLTester;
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

    /** One shard in OpenSearch 3.10.1. Ranked orders are compared only for clear scores in the same order in 2.19.9. */
    @Test
    public void testOpenSearch() throws Throwable
    {
        createProducts();
        JsonNode fixture = JsonUtils.JSON_OBJECT_MAPPER.readTree(Files.readAllBytes(Paths.get("test/data/opensearch-3.10.1.json")));
        fixture.get("documents").fields().forEachRemaining(entry -> {
            ObjectNode document = (ObjectNode) entry.getValue();
            JsonNode embedding = document.remove("embedding");
            Vector<Float> vector = embedding == null ? null : new Vector<>(JsonUtils.JSON_OBJECT_MAPPER.convertValue(embedding, Float[].class));
            execute("INSERT INTO %s (id, doc, embedding) VALUES (?, ?, ?)", entry.getKey(), document.toString(), vector);
        });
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
