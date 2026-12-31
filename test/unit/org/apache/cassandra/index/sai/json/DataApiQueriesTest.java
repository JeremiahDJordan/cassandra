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

import com.datastax.driver.core.Row;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.Test;

import org.apache.cassandra.index.json.JsonCQLTester;
import org.apache.cassandra.utils.JsonUtils;

import static org.assertj.core.api.Assertions.assertThat;

public class DataApiQueriesTest extends JsonCQLTester
{
    private String index;

    private void createProducts()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, embedding vector<float, 4>)");
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'name'}");
        createIndex("CREATE CUSTOM INDEX ON %s (embedding) USING 'StorageAttachedIndex'");
    }

    @Test
    public void testDataApi() throws Throwable
    {
        createProducts();
        JsonNode fixture = JsonUtils.JSON_OBJECT_MAPPER.readTree(Files.readAllBytes(Paths.get("test/data/data-api-1.0.58.json")));
        fixture.get("documents").fields().forEachRemaining(entry -> {
            ObjectNode document = (ObjectNode) entry.getValue();
            JsonNode embedding = document.remove("$vector");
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
                    check(test, i++ % 4 == 0);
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
        boolean vector = body.contains("\"$vector\"");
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
            assertInvalidMessage("count(*) is not supported with $vector", "SELECT count(*)" + where, body);
        else
            assertThat(executeNet("SELECT count(*)" + where, body).one().getLong(0)).isEqualTo(ids.size());
    }

    @Test
    public void testBesidePaths() throws Throwable
    {
        createProducts();
        execute("INSERT INTO %s (id, doc) VALUES ('a', '{\"name\":\"River Walk\",\"price\":2}')");
        execute("INSERT INTO %s (id, doc) VALUES ('b', '{\"name\":\"River Walk\",\"price\":1}')");
        String select = "SELECT id FROM %s WHERE expr(" + index + ", ?)";
        String filter = "{\"filter\":{\"name\":\"River Walk\"}}";
        assertRows(execute(select + " AND doc.price > 1", filter), row("a"));
        assertRows(execute(select + " ORDER BY doc.price", filter), row("b"), row("a"));
        assertEmpty(execute(select, "{\"filter\":{\"name\":\"river\"}}"));
        assertEmpty(execute(select, "{\"filter\":{\"name.keyword\":\"River Walk\"}}"));
        assertInvalidMessage("two orders", select + " ORDER BY doc.price", "{\"sort\":{\"price\":1}}");
        String many = "{\"filter\":{\"$and\":[" + String.join(",", Collections.nCopies(64, "{\"price\":1}")) + "]}}";
        assertRows(execute(select, many), row("b"));
        assertInvalidMessage("64 clauses", select + " AND doc.price = 1", many);
        assertInvalidMessage("LIMIT", select, "{\"sort\":{\"$vector\":[1,0,0,0]}}");
        assertInvalidMessage("filter.name.$match", select, "{\"filter\":{\"name\":{\"$match\":\"river\"}}}");
    }

    @Test
    public void testInternalExpression() throws Throwable
    {
        createProducts();
        execute("INSERT INTO %s (id, doc) VALUES ('a', '{\"name\":\"River Walk\",\"price\":2}')");
        String select = "SELECT id FROM %s WHERE expr(" + index + ", ?)";
        String expression = "{\"filter\":{\"name\":{\"$match\":\"river\"}}}";
        assertInvalidMessageNet("filter.name.$match", select, expression);
        assertInvalidMessageNet("filter.name.$match", select.replace("?", "'" + expression + "'") + " AND doc.price = 2");
        String count = "SELECT count(*) FROM %s WHERE expr(" + index + ", ?)";
        assertRows(execute(count, "{\"query\":{\"match\":{\"name\":\"river\"}}}"), row(1L));
        assertRows(execute(count, "{\"filter\":{\"price\":2},\"sort\":{\"price\":-1}}"), row(1L));
    }
}
