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

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.UnaryOperator;

import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.audit.AuditLogEntry;
import org.apache.cassandra.audit.AuditLogManager;
import org.apache.cassandra.audit.InMemoryAuditLogger;
import org.apache.cassandra.cql3.QueryEvents;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.PointType;
import org.apache.cassandra.db.marshal.PolygonType;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.db.marshal.RedactionUtil;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.SyntaxException;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.JsonCQLTester;
import org.apache.cassandra.index.sai.disk.json.PatternWalks;
import org.apache.cassandra.index.sai.geo.GeoUtils;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Conditions and orders on paths of a document in CQL. Each is tested by the rows that it finds.
 */
public class DocumentPathsTest extends JsonCQLTester
{
    private String index;
    private List<String> allIds;

    @Before
    public void createBooks() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, note text, votes int, m map<text, int>)");
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, summary'}");
        insert("walk", "{\"title\": \"River Walks\", \"price\": 18.5, \"tags\": [\"walk\", \"river\"], \"inStock\": true, \"edition\": {\"year\": 2025, \"pages\": 96}, \"sizes\": [38, 44]}");
        insert("night", "{\"title\": \"Night trains\", \"summary\": \"A river of light\", \"price\": 25, \"tags\": \"night\", \"inStock\": false, \"sale\": null, \"sizes\": [36, 40]}");
        insert("maps", "{\"title\": \"Maps\", \"price\": \"free\", \"tags\": [], \"a.b\": 7, \"a b\": 1, \"sale\": 15}");
        insert("odd", "{\"price\": 2, \"tags\": [null, \"walk\"], \"Price\": 1, \"at\": {\"$date\": 1700000000000}, \"key\": {\"$uuid\": \"5b6962dd-3f90-4c93-8f61-eabfa4a803e2\"}}");
        insert("empty", "{}");
        allIds = List.of("walk", "night", "maps", "odd", "empty");
    }

    private void insert(String id, String doc)
    {
        execute("INSERT INTO %s (id, doc) VALUES (?, ?)", id, doc);
    }

    private List<String> ids(String clauses, Object... values)
    {
        List<String> ids = new ArrayList<>();
        for (UntypedResultSet.Row row : execute("SELECT id FROM %s WHERE " + clauses.replace("%", "%%"), values))
            ids.add(row.getString("id"));
        return ids;
    }

    private void assertFinds(String condition, String... expected)
    {
        assertThat(ids(condition)).as(condition).containsExactlyInAnyOrder(expected);
        // all others, whether or not they have a value
        List<String> others = new ArrayList<>(allIds);
        others.removeAll(List.of(expected));
        assertThat(ids("NOT (" + condition + ')')).as("NOT (" + condition + ')').containsExactlyInAnyOrderElementsOf(others);
        assertThat(execute("SELECT count(*) FROM %s WHERE " + condition.replace("%", "%%")).one().getLong("count")).as(condition).isEqualTo(expected.length);
    }

    private void assertInvalid(String clauses, String message)
    {
        assertThatThrownBy(() -> ids(clauses)).as(clauses).hasMessageContaining(message);
    }

    @Test
    public void testConditions() throws Throwable
    {
        beforeAndAfterFlush(() -> {
            assertFinds("doc.price = 25", "night");
            assertFinds("doc.price = 025", "night");
            assertFinds("doc.price = 25.", "night");
            assertFinds("doc.price < 20", "walk", "odd");
            assertFinds("doc.price BETWEEN 18.5 AND 25", "walk", "night");
            assertFinds("doc.price != 25", "walk", "maps", "odd");
            assertFinds("doc.price IN (25, 'free')", "night", "maps");
            assertFinds("doc.price NOT IN (25, 'free')", "walk", "odd");
            assertFinds("doc.Price = 1", "odd");
            assertFinds("doc.\"price\" = 2", "odd");
            assertFinds("doc.inStock = true", "walk");
            assertFinds("doc.tags = 'walk'", "walk", "odd");
            assertFinds("doc.tags = ['walk', 'river']", "walk");
            assertFinds("doc.tags = []", "maps");
            assertFinds("doc.tags CONTAINS 'walk'", "walk", "odd");
            assertFinds("doc.tags CONTAINS 'night'");
            assertFinds("doc.tags CONTAINS null", "odd");
            assertFinds("doc.tags NOT CONTAINS 'walk'", "night", "maps", "empty");
            assertFinds("doc.sizes CONTAINS > 40", "walk");
            assertFinds("doc.tags[0] = 'walk'", "walk");
            assertFinds("doc.tags['0'] = 'walk'");
            assertFinds("doc.tags[1] = 'river'", "walk");
            assertFinds("doc.tags[1] = 'walk'", "odd");
            assertFinds("doc.edition.year = 2025", "walk");
            assertFinds("doc.edition = {'year': 2025, 'pages': 96}", "walk");
            assertFinds("doc.edition = {'pages': 96, 'year': 2025}");
            assertFinds("doc.edition = {}");
            assertFinds("doc.\"a.b\" = 7", "maps");
            assertFinds("doc['a b'] = 1", "maps");
            assertFinds("doc.sale = null", "night");
            assertFinds("doc.sale != null", "maps");
            assertFinds("doc.sale IS NULL", "walk", "night", "odd", "empty");
            assertFinds("doc.sale IS NOT NULL", "maps");
            assertFinds("doc.sale IS MISSING", "walk", "odd", "empty");
            assertFinds("doc.sale IS NOT MISSING", "night", "maps");
            assertFinds("collection_count(doc.tags) = 2", "walk", "odd");
            assertFinds("collection_count(doc.tags) != 2", "maps");
            assertFinds("collection_count(doc.tags) < 2", "maps");
            assertFinds("collection_count(doc.tags) >= -1", "walk", "maps", "odd");
            assertFinds("doc.key = 5b6962dd-3f90-4c93-8f61-eabfa4a803e2", "odd");
            assertFinds("doc.at = (timestamp) 1700000000000", "odd");
        });
    }

    private void assertFilterFinds(String filter, String... expected)
    {
        String search = "{\"filter\": " + filter + '}';
        List<String> ids = new ArrayList<>();
        for (UntypedResultSet.Row row : executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?)", search))
            ids.add(row.getString("id"));
        assertThat(ids).as(filter).containsExactlyInAnyOrder(expected);
        assertThat(executeLocalSearch("SELECT count(*) FROM %s WHERE expr(" + index + ", ?)", search).one().getLong("count")).as(filter).isEqualTo(expected.length);
    }

    /**
     * Some documents have a string at the path and others an array, and more match than the strings that match are kept for.
     */
    @Test
    public void testPatternsOnStringsAndElements() throws Throwable
    {
        // longer than its key
        String cut = "jav" + "x".repeat(130);
        insert("s1", "{\"t\": \"java\"}");
        insert("s2", "{\"t\": \"javascript\"}");
        insert("s3", "{\"t\": \"" + cut + "a\"}");
        insert("s4", "{\"t\": \"" + cut + "b\"}");
        insert("a1", "{\"t\": [\"other\", \"java\"], \"o\": [{\"b\": \"x\"}, {\"b\": \"java\"}]}");
        insert("a2", "{\"t\": [\"other\"], \"o\": [{\"b\": \"x\"}]}");
        insert("a3", "{\"t\": [1, \"" + cut + "a\"], \"o\": [{\"b\": \"" + cut + "a\"}]}");
        insert("a4", "{\"t\": [\"" + cut + "b\", null], \"o\": [{\"b\": \"" + cut + "b\"}]}");
        PatternWalks.keepRows(1);
        try
        {
            beforeAndAfterFlush(() -> {
                assertFilterFinds("{\"t\": {\"$like\": \"jav%\"}}", "s1", "s2", "s3", "s4", "a1", "a3", "a4");
                assertFilterFinds("{\"t\": {\"$like\": \"jav%a\"}}", "s1", "s3", "a1", "a3");
                assertFilterFinds("{\"t\": {\"$like\": \"%java\"}}", "s1", "a1");
                assertFilterFinds("{\"t\": {\"$fuzzy\": \"jaba\"}}", "s1", "a1");
                assertFilterFinds("{\"o.&+.b\": {\"$like\": \"jav%\"}}", "a1", "a3", "a4");
                assertFilterFinds("{\"o.&+.b\": {\"$like\": \"jav%a\"}}", "a1", "a3");
            });
        }
        finally
        {
            PatternWalks.reset();
        }
    }

    @Test
    public void testArraysWithoutValues() throws Throwable
    {
        execute("TRUNCATE %s");
        insert("null", "{\"o\": [{\"b\": [null]}], \"p\": [null]}");
        insert("array", "{\"o\": [{\"b\": [[]]}], \"p\": [[]]}");
        insert("object", "{\"o\": [{\"b\": [{}]}], \"p\": [{}]}");
        insert("nested", "{\"o\": [{\"b\": [[1]]}], \"p\": [[1]]}");
        insert("value", "{\"o\": [{\"b\": [1]}], \"p\": [1]}");
        insert("several", "{\"o\": [{\"b\": null}, {\"b\": 1}], \"p\": [null, 1]}");
        beforeAndAfterFlush(() -> {
            for (String path : List.of("o.&+.b", "p"))
            {
                assertFilterFinds("{\"" + path + "\": {\"$hasValue\": true}}", "nested", "value", "several");
                assertFilterFinds("{\"" + path + "\": {\"$hasValue\": false}}", "null", "array", "object");
            }
        });
    }

    @Test
    public void testTexts() throws Throwable
    {
        beforeAndAfterFlush(() -> {
            assertFinds("doc.title LIKE 'River%'", "walk");
            assertFinds("doc.title LIKE '%'", "walk", "night", "maps");
            assertFinds("doc.title NOT LIKE '%s'", "odd", "empty");
            assertFinds("doc.title REGEX '[RM].*'", "walk", "maps");
            assertFinds("doc.title FUZZY 'Mops'", "maps");
            assertFinds("doc.title FUZZY 'Moops'~1");
            assertFinds("doc.title : 'river'", "walk");
            assertFinds("(doc.title, doc.summary) : 'river'", "walk", "night");
            assertFinds("doc.title : '\"night trains\"'", "night");
            assertFinds("doc.title : '\"trains night\"'");
            assertFinds("doc.title : '\"trains night\"~2'", "night");
            assertFinds("doc.title : '\"trains night\"~02'", "night");
            assertFinds("doc.title TOKEN_LIKE 'WALK%'", "walk");
            assertFinds("doc.title TOKEN_REGEX 'tr.*'", "night");
            assertFinds("doc.title TOKEN_FUZZY 'rivre'~1", "walk");
        });
    }

    @Test
    public void testGroups() throws Throwable
    {
        beforeAndAfterFlush(() -> {
            assertFinds("(doc.price = 25 OR doc.tags = 'walk')", "walk", "night", "odd");
            assertFinds("doc.price > 1 AND doc.tags = 'walk' AND NOT (doc.inStock = true)", "odd");
            assertFinds("(doc.inStock IS NULL AND (doc.price = 2 OR NOT (doc.price > 0 OR doc.sale = 15)))", "odd", "empty");
            assertThat(ids("id IN ('walk', 'maps') AND doc.price IS NOT NULL")).containsExactlyInAnyOrder("walk", "maps");
            assertThat(ids("expr(" + index + ", '{\"filter\": {\"price\": {\"$gt\": 1}}}') AND doc.tags = 'walk' AND doc.sale IS MISSING")).containsExactlyInAnyOrder("walk", "odd");
        });
        String different = "doc.price != 40";
        assertThat(ids(String.join(" AND ", Collections.nCopies(64, different)))).containsExactlyInAnyOrder("walk", "night", "maps", "odd");
        assertInvalid(String.join(" AND ", Collections.nCopies(65, different)), "More than 64 conditions");
        for (String filtering : List.of("", " ALLOW FILTERING"))
            assertInvalid("doc.price = 1 AND votes = 2" + filtering, "can only restrict the full partition key");
        assertInvalid("doc.price = 1 OR votes = 2", "votes = 2 can't be in an OR or a NOT with a condition on a document path");
        assertInvalid("id = 'walk' AND doc.price = 1 OR doc.price = 2", "id = 1 AND (doc.a = 1 OR doc.b = 2)");
        assertInvalid("doc.price = 1 OR expr(" + index + ", '{}')", "expr() can only be combined with other conditions by AND");
        assertInvalid("NOT (doc.price = 1 AND expr(" + index + ", '{}'))", "expr() can only be combined with other conditions by AND");
    }

    @Test
    public void testOrders() throws Throwable
    {
        beforeAndAfterFlush(() -> {
            assertThat(ids("doc.price > 0 ORDER BY doc.price LIMIT 5")).containsExactly("odd", "walk", "night");
            assertThat(ids("doc.price > 0 ORDER BY doc.price DESC LIMIT 5")).containsExactly("night", "walk", "odd");
            assertThat(ids("doc.price > 0 ORDER BY doc.title LIMIT 5")).containsExactly("night", "walk", "odd");
            assertThat(ids("doc.price > 0 ORDER BY doc.title DESC NULLS FIRST LIMIT 5")).containsExactly("odd", "walk", "night");
            assertThat(ids("doc.price > 0 ORDER BY doc.inStock DESC, id LIMIT 5")).containsExactly("walk", "night", "odd");
            assertThat(ids("expr(" + index + ", '{\"filter\": {\"tags\": \"walk\"}}') ORDER BY doc.price DESC LIMIT 5")).containsExactly("walk", "odd");
        });
        assertThat(ids("expr(" + index + ", '{\"sort\": {}}') AND doc.price > 0 ORDER BY doc.price LIMIT 5")).containsExactly("odd", "walk", "night");
        for (String filter : List.of("doc.price > 0", "expr(" + index + ", '{\"filter\": {\"price\": {\"$gt\": 0}}}')"))
            assertThat(ids(filter + " AND id IN ('walk', 'odd', 'night', 'maps') ORDER BY id DESC LIMIT 5")).as(filter).containsExactly("walk", "odd", "night");
        assertInvalid("expr(" + index + ", '{\"sort\": {\"title\": 1}}') ORDER BY id LIMIT 5", "The query has two orders");
        assertInvalid("doc.price > 0 ORDER BY votes LIMIT 5", "ORDER BY votes can't be combined");
        assertInvalid("expr(" + index + ", '{\"sort\": {\"title\": 1}}') ORDER BY doc.price LIMIT 5", "The query has two orders");
        assertInvalid("doc.price > 0 ORDER BY doc.price, doc.price DESC LIMIT 5", "twice");
    }

    @Test
    public void testRanks() throws Throwable
    {
        insert("two", "{\"title\": \"river river\", \"summary\": \"walk\"}");
        insert("code", "{\"title\": \"ab2024\", \"summary\": \"code\"}");
        beforeAndAfterFlush(() -> {
            assertRanked("ORDER BY doc.title BM25 OF 'river' LIMIT 5", "", "two", "walk");
            assertRanked("ORDER BY (doc.title, doc.summary) BM25 OF 'river' LIMIT 5", "", "two", "walk", "night");
            assertRanked("ORDER BY (doc.title, doc.summary^100) BM25 OF 'river' LIMIT 5", "", "night", "two", "walk");
            // all words are needed, each at one of the paths
            assertRanked("ORDER BY (doc.title, doc.summary) BM25 OF 'river walk' LIMIT 5", "", "two");
            assertRanked("ORDER BY (doc.title, doc.summary) BM25 OF 'river walk' LIMIT 5", " WITH bm25_options = {'type': 'best_fields'}");
            assertRanked("ORDER BY (doc.title, doc.summary) BM25 OF 'river walk' LIMIT 5", " WITH bm25_options = {'type': 'most_fields'}");
            assertRanked("ORDER BY doc.title BM25 OF 'river trains' LIMIT 5", " WITH bm25_options = {'minimum_should_match': '50%'}", "night", "two", "walk");
            assertRanked("ORDER BY doc.title BM25 OF 'rivre' LIMIT 5", " WITH bm25_options = {'fuzziness': 'AUTO'}", "two", "walk");
            assertRanked("ORDER BY doc.title BM25 OF 'ab2025' LIMIT 5", " WITH bm25_options = {'fuzziness': 'AUTO'}", "code");
            assertRanked("ORDER BY doc.title BM25 OF 'night t' LIMIT 5", " WITH bm25_options = {'prefix': 'true'}", "night");
            assertRanked("ORDER BY doc.title BM25 OF 'night x' LIMIT 5", " WITH bm25_options = {'prefix': 'true'}");
            assertRanked("ORDER BY (doc.title^3, doc.summary^2) BM25 OF 'river w' LIMIT 5", " WITH bm25_options = {'prefix': 'true'}", "two", "walk");
            assertRanked("ORDER BY doc.title BM25 OF 'night tra' LIMIT 5", " WITH bm25_options = {'prefix': 'true'}", "night");
            assertRanked("WHERE doc.price > 0 ORDER BY doc.title BM25 OF 'river' LIMIT 5", "", "walk");
            assertThat(execute("SELECT id, score() AS s FROM %s ORDER BY doc.title BM25 OF 'river' LIMIT 1").one().getFloat("s")).isPositive();
        });
        for (String order : List.of("ORDER BY doc.title BM25 OF 'river' DESC LIMIT 5", "ORDER BY doc.title BM25 OF 'river', doc.price LIMIT 5", "ORDER BY (doc.title, doc.title) BM25 OF 'river' LIMIT 5"))
            assertThatThrownBy(() -> execute("SELECT id FROM %s " + order)).as(order).hasMessageContaining("BM25 OF");
        assertThatThrownBy(() -> execute("SELECT id FROM %s ORDER BY doc.body BM25 OF 'river' LIMIT 5")).hasMessageContaining("the path is not in the text_paths");
        assertThat(execute("SELECT id FROM %s ORDER BY (doc.title^?, doc.summary) BM25 OF ? LIMIT 1", 2f, "river").one().getString("id")).isEqualTo("two");
    }

    /**
     * A word that only one of the analyzers leaves out is looked for at the other path.
     */
    @Test
    public void testRanksWithDifferentAnalyzers() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, body', 'index_analyzer.title': 'english', 'index_analyzer.body': 'standard'}");
        insert("body", "{\"body\": \"the river\"}");
        insert("title", "{\"title\": \"river\"}");
        insert("both", "{\"title\": \"river\", \"body\": \"the river\"}");
        insert("the", "{\"body\": \"the\"}");
        insert("bodyRiver", "{\"body\": \"river\"}");
        insert("other", "{\"title\": \"the\"}");
        beforeAndAfterFlush(() -> {
            for (String type : List.of("best_fields_per_word", "cross_fields", "best_fields", "most_fields"))
            {
                String clauses = "SELECT %s FROM %%s ORDER BY (doc.title, doc.body) BM25 OF 'the river' LIMIT 10 WITH bm25_options = {'operator': 'OR', 'type': '" + type + "'}";
                assertRowsIgnoringOrder(execute(String.format(clauses, "id")), row("body"), row("title"), row("both"), row("the"), row("bodyRiver"));
                assertRows(execute(String.format(clauses, "count(*)")), row(5L));
            }
            for (String type : List.of("best_fields", "most_fields"))
            {
                String clauses = "SELECT %s FROM %%s ORDER BY (doc.title, doc.body) BM25 OF 'the river' LIMIT 10 WITH bm25_options = {'type': '" + type + "'}";
                assertRowsIgnoringOrder(execute(String.format(clauses, "id")), row("body"), row("title"), row("both"));
                assertRows(execute(String.format(clauses, "count(*)")), row(3L));
            }
            // most_fields adds both qualifying paths, so "both" ranks ahead of "body" and "title"
            assertThat(execute("SELECT id FROM %s ORDER BY (doc.title, doc.body) BM25 OF 'the river' LIMIT 1 WITH bm25_options = {'type': 'most_fields'}").one().getString("id")).isEqualTo("both");
            // best_fields with tie_breaker adds a share of the other qualifying path, between 0.0 and most_fields
            float bestOnly = execute("SELECT score() AS s FROM %s ORDER BY (doc.title, doc.body) BM25 OF 'the river' LIMIT 1 WITH bm25_options = {'type': 'best_fields'}").one().getFloat("s");
            float bestTied = execute("SELECT score() AS s FROM %s ORDER BY (doc.title, doc.body) BM25 OF 'the river' LIMIT 1 WITH bm25_options = {'type': 'best_fields', 'tie_breaker': '0.3'}").one().getFloat("s");
            float mostAll = execute("SELECT score() AS s FROM %s ORDER BY (doc.title, doc.body) BM25 OF 'the river' LIMIT 1 WITH bm25_options = {'type': 'most_fields'}").one().getFloat("s");
            assertThat(execute("SELECT id FROM %s ORDER BY (doc.title, doc.body) BM25 OF 'the river' LIMIT 1 WITH bm25_options = {'type': 'best_fields', 'tie_breaker': '0.3'}").one().getString("id")).isEqualTo("both");
            assertThat(bestTied).isGreaterThan(bestOnly).isLessThan(mostAll);
            // most_fields with tie_breaker is the same as best_fields with it
            assertThat(execute("SELECT score() AS s FROM %s ORDER BY (doc.title, doc.body) BM25 OF 'the river' LIMIT 1 WITH bm25_options = {'type': 'most_fields', 'tie_breaker': '0.3'}").one().getFloat("s")).isEqualTo(bestTied);
            // title (english) has only one word for "the river", so minimum_should_match 2 disqualifies title and scores only body
            for (String type : List.of("best_fields", "most_fields"))
            {
                String clauses = "SELECT %s FROM %%s ORDER BY (doc.title, doc.body) BM25 OF 'the river' LIMIT 10 WITH bm25_options = {'type': '" + type + "', 'minimum_should_match': '2'}";
                assertRowsIgnoringOrder(execute(String.format(clauses, "id")), row("body"), row("both"));
                assertRows(execute(String.format(clauses, "count(*)")), row(2L));
                List<Float> scores = new ArrayList<>();
                execute(String.format(clauses, "score() AS s")).forEach(r -> scores.add(r.getFloat("s")));
                assertThat(scores).hasSize(2);
                assertThat(scores.get(0)).isEqualTo(scores.get(1));
            }
            assertRows(execute("SELECT id FROM %s ORDER BY doc.title BM25 OF 'the river' LIMIT 10 WITH bm25_options = {'minimum_should_match': '2'}"));
            assertRows(execute("SELECT count(*) FROM %s ORDER BY doc.title BM25 OF 'the river' LIMIT 10 WITH bm25_options = {'minimum_should_match': '2'}"), row(0L));
        });
    }

    /**
     * A count finds the same rows, without their order.
     */
    private void assertRanked(String clauses, String options, String... expected)
    {
        List<String> ids = new ArrayList<>();
        for (UntypedResultSet.Row row : execute("SELECT id FROM %s " + clauses + options.replace("%", "%%")))
            ids.add(row.getString("id"));
        assertThat(ids).as(clauses + options).containsExactly(expected);
        assertThat(execute("SELECT count(*) FROM %s " + clauses + options.replace("%", "%%")).one().getLong("count")).as(clauses + options).isEqualTo(expected.length);
    }

    @Test
    public void testMarkers()
    {
        assertThat(ids("doc.price < (double) ?", 20.0)).containsExactlyInAnyOrder("walk", "odd");
        assertThat(ids("doc.price = (float) ? AND doc.tags = (text) ?", 18.5f, "river")).containsExactly("walk");
        assertThat(ids("doc.tags IN (list<text>) ?", List.of("river", "night"))).containsExactlyInAnyOrder("walk", "night");
        assertThat(ids("doc.edition = (map<text, int>) ?", java.util.Map.of("x", 1))).isEmpty();
        assertThat(ids("collection_count(doc.tags) = ?", 0)).containsExactly("maps");
        assertThat(ids("doc.title : ?", "maps")).containsExactly("maps");
        assertInvalid("doc.price = ?", "as in (text) ? or (double) ?");
        assertInvalid("doc.tags IN ?", "as in doc.tags IN (list<text>) ?");
        assertThatThrownBy(() -> ids("doc.price = (int) ?", (Object) null)).hasMessageContaining("Invalid null value for doc.price");
        assertThatThrownBy(() -> ids("doc.price = (decimal) ?", new BigDecimal("1e2147483647"))).hasMessageContaining("more digits than");
        assertThatThrownBy(() -> ids("doc.at = (map<text, bigint>) ?", java.util.Map.of("$date", 1L))).hasMessageContaining("begins with $");
        assertInvalid("doc.at < {'$date': 1700000000000}", "begins with $");
        assertThatThrownBy(() -> ids("doc.price = (double) ?", Double.NaN)).hasMessageContaining("A document has no value like NaN");
    }

    /**
     * Conditions on elements at a place, among arrays that have the value somewhere else and objects with a member of the same name.
     */
    @Test
    public void testPlacesInArrays() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'pattern_paths': 'v.x'}");
        insert("a", "{\"v\": [{\"x\": 1}, {\"x\": 2}, {\"x\": 3}]}");
        insert("b", "{\"v\": [{\"x\": 3}, {\"x\": [2, 5]}, 7]}");
        insert("c", "{\"v\": {\"0\": {\"x\": 1}, \"1\": {\"x\": 2}, \"2\": 7}}");
        insert("d", "{\"v\": [2, null, {\"x\": null}, {}]}");
        insert("e", "{\"v\": []}");
        insert("f", "{\"v\": [[{\"x\": 1}, {\"x\": 2}], [3, 4]]}");
        insert("g", "{\"v\": [{\"x\": \"first\"}, {\"x\": \"second\"}]}");
        insert("h", "{}");
        allIds = List.of("a", "b", "c", "d", "e", "f", "g", "h");
        beforeAndAfterFlush(() -> {
            assertFinds("doc.v[0].x = 1", "a");
            assertFinds("doc.v['0'].x = 1", "c");
            assertFinds("doc.v[1].x = 2", "a", "b");
            assertFinds("doc.v['1'].x = 2", "c");
            assertFinds("doc.v[1].x = 1");
            assertFinds("doc.v[2] = 7", "b");
            assertFinds("doc.v['2'] = 7", "c");
            assertFinds("doc.v[0] = 2", "d");
            // = looks into an array at the end of a path
            assertFinds("doc.v[1] = 4", "f");
            assertFinds("doc.v[1][1] = 4", "f");
            assertFinds("doc.v[1][0] = 4");
            assertFinds("doc.v[0][1].x = 2", "f");
            assertFinds("doc.v[1].x IN (2, 5)", "a", "b");
            assertFinds("doc.v[1].x > 1", "a");
            assertFinds("doc.v[1].x > 1 AND doc.v[2].x < 9", "a");
            assertFinds("doc.v[1].x CONTAINS 5", "b");
            assertFinds("collection_count(doc.v[1].x) = 2", "b");
            assertFinds("collection_count(doc.v[1]) = 2", "f");
            assertFinds("doc.v[1].x LIKE 's%'", "g");
            assertFinds("doc.v[1].x LIKE '%econ%'", "g");
            assertFinds("doc.v[0].x LIKE '%econ%'");
            assertFinds("doc.v[1] = null", "d");
            assertFinds("doc.v[2].x = null", "d");
            assertFinds("doc.v[2].x IS NULL", "b", "c", "d", "e", "f", "g", "h");
            assertFinds("doc.v[2].x IS MISSING", "b", "c", "e", "f", "g", "h");
            assertFinds("doc.v[2].x IS NOT NULL", "a");
            assertFinds("doc.v[1] IS NOT MISSING", "a", "b", "d", "f", "g");
            assertFinds("doc.v[1].x != 2", "g");
            assertFinds("NOT (doc.v[1].x = 2)", "c", "d", "e", "f", "g", "h");
            assertFinds("doc.v[0] = {'x': 1}", "a");
            assertFinds("doc.v[1] = {'x': 2}", "a");
            assertFinds("doc.v = [[{'x': 1}, {'x': 2}], [3, 4]]", "f");
            assertFinds("doc.v CONTAINS {'x': 3}", "a", "b");
            assertFinds("doc.v CONTAINS {'x': [2, 5]}", "b");
            assertFinds("doc.v CONTAINS [3, 4]", "f");
            assertFinds("doc.v CONTAINS [4, 3]");
            assertFinds("doc.v CONTAINS {}", "d");
            assertFinds("NOT (doc.v CONTAINS {'x': 3})", "c", "d", "e", "f", "g", "h");
            assertThat(ids("doc.v[0].x > 0 ORDER BY doc.v[0].x DESC")).containsExactly("b", "a");
        });
        for (String path : List.of("doc.v[1].x", "doc.v[0][1]", "doc.v[12]"))
            assertInvalid("doc.v[0].x > 0 ORDER BY " + path, "ORDER BY " + path + " isn't supported. An order by an element is only possible for the first one, as in " + path.replaceAll("\\[\\d+]", "[0]"));
    }

    /**
     * Conditions on one element. Of two in a body, the documents often have the one value in one element and the other in another.
     */
    @Test
    public void testOneElement() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'pattern_paths': 'items.color', 'text_paths': 'items.color'}");
        insert("shoe", "{\"items\": [{\"color\": \"red\", \"stock\": 0}, {\"color\": \"blue\", \"stock\": 5}], \"tags\": [\"sale\", \"new\"], \"sizes\": [30, 50]}");
        insert("hat", "{\"items\": [{\"color\": \"red\", \"stock\": 2, \"sizes\": [{\"n\": 36}, {\"n\": 40}]}, {\"sizes\": [{\"n\": 44}]}], \"tags\": \"sale\", \"sizes\": [39]}");
        insert("bag", "{\"items\": [{}, {\"color\": null, \"stock\": 7}], \"tags\": [[\"sale\"], null], \"sizes\": [38, \"39\"]}");
        insert("single", "{\"items\": {\"color\": \"red\", \"stock\": 9}, \"tags\": []}");
        insert("numbers", "{\"items\": [7], \"m\": [[1, 5], [6]]}");
        insert("empty", "{\"items\": []}");
        insert("none", "{}");
        allIds = List.of("shoe", "hat", "bag", "single", "numbers", "empty", "none");
        beforeAndAfterFlush(() -> {
            assertFinds("doc.items[*].color = 'red'", "shoe", "hat");
            assertFinds("doc.items CONTAINS (color = 'red')", "shoe", "hat");
            assertFinds("doc.items CONTAINS (color = 'red' AND stock > 0)", "hat");
            assertFinds("doc.items[*].color = 'red' AND doc.items[*].stock > 0", "shoe", "hat");
            assertFinds("doc.items CONTAINS (color = 'blue' OR stock = 7)", "shoe", "bag");
            assertFinds("doc.items CONTAINS (color = 'red' AND NOT (stock > 0))", "shoe");
            assertFinds("doc.items CONTAINS (color = 'red' OR NOT (stock > 0))", "shoe", "hat", "bag");
            assertFinds("doc.items CONTAINS (stock > 1 AND (color = 'blue' OR color IS NULL))", "shoe", "bag");
            // only elements that are objects are asked
            assertFinds("doc.items[*].color IS NULL", "hat", "bag");
            assertFinds("doc.items[*].color IS MISSING", "hat", "bag");
            assertFinds("doc.items[*].color = null", "bag");
            assertFinds("doc.items[*].color IS NOT NULL", "shoe", "hat");
            assertFinds("doc.items[*].color IS NOT MISSING", "shoe", "hat", "bag");
            assertFinds("doc.items CONTAINS (NOT (color = 'red'))", "shoe", "hat", "bag");
            // the condition is about one element, also where it has two parts or is a negation
            assertFinds("doc.items[*].color != 'red'", "shoe");
            assertFinds("doc.items[*].color NOT IN ('red', 'green')", "shoe");
            assertFinds("doc.items[*].color IN ('blue', 'green')", "shoe");
            assertFinds("doc.items[*].stock BETWEEN 1 AND 4", "hat");
            assertFinds("doc.items CONTAINS (stock >= 1 AND stock < 5)", "hat");
            assertFinds("doc.items[*].stock >= 1 AND doc.items[*].stock < 5", "shoe", "hat");
            assertFinds("doc.items[*].color LIKE 'b%'", "shoe");
            assertFinds("doc.items[*].color LIKE '%lue%'", "shoe");
            assertFinds("doc.items[*].color NOT LIKE '%e%'", "hat", "bag");
            assertFinds("doc.items[*].color REGEX 'bl.*'", "shoe");
            assertFinds("doc.items[*].color FUZZY 'bleu'", "shoe");
            assertFinds("doc.items CONTAINS (color LIKE 'r%' AND stock = 2)", "hat");
            // arrays in elements
            assertFinds("doc.items[*].sizes[*].n = 44", "hat");
            assertFinds("doc.items[*].sizes[0].n = 44", "hat");
            assertFinds("doc.items[*].sizes[0].n = 40");
            assertFinds("doc.items[0].sizes[*].n = 40", "hat");
            assertFinds("doc.items[0].sizes[*].n = 44");
            assertFinds("doc.items CONTAINS (color = 'red' AND sizes[*].n = 40)", "hat");
            assertFinds("doc.items CONTAINS (color = 'red' AND sizes CONTAINS (n = 44))");
            assertFinds("doc.items CONTAINS (sizes[0].n IS NULL)", "shoe", "bag");
            assertFinds("collection_count(doc.items[*].sizes) = 2", "hat");
            assertFinds("doc.items CONTAINS (collection_count(sizes) = 1 AND color IS NULL)", "hat");
            assertFinds("doc.items CONTAINS (sizes CONTAINS {'n': 36})", "hat");
            // the elements themselves
            assertFinds("doc.tags[*] = 'sale'", "shoe");
            assertFinds("doc.tags CONTAINS (= 'sale')", "shoe");
            assertFinds("doc.tags = 'sale'", "shoe", "hat");
            assertFinds("doc.tags[*][*] = 'sale'", "bag");
            assertFinds("doc.tags[*] = null", "bag");
            assertFinds("doc.tags[*] IN ('new', 'old')", "shoe");
            assertFinds("doc.tags[*] != 'sale'", "shoe", "bag");
            assertFinds("doc.tags[*] LIKE 'n%'", "shoe");
            assertFinds("doc.sizes CONTAINS (>= 38 AND < 41)", "hat", "bag");
            assertFinds("doc.sizes[*] BETWEEN 38 AND 41", "hat", "bag");
            assertFinds("doc.sizes[*] >= 38 AND doc.sizes[*] < 41", "shoe", "hat", "bag");
            assertFinds("doc.sizes CONTAINS (< 35 OR > 45)", "shoe");
            assertFinds("doc.sizes CONTAINS (> 38 AND != 50)", "hat");
            assertFinds("doc.m[*] = 5");
            assertFinds("doc.m[*][*] = 5", "numbers");
            assertFinds("doc.m[1][*] = 6", "numbers");
            assertFinds("doc.m[0][*] = 6");
            assertFinds("doc.m[*][1] = 5", "numbers");
            assertFinds("doc.m[*][0] = 5");
            assertFinds("doc.m[*] = [6]", "numbers");
            assertFinds("doc.items[*] = {}", "bag");
            assertFinds("doc.items[*] = 7", "numbers");
        });
        for (String order : List.of("doc.items[*].stock", "doc.sizes[*]"))
            assertInvalid("doc.items[*].stock > 0 ORDER BY " + order, "ORDER BY " + order + " isn't supported");
        assertInvalid("doc.m CONTAINS ([0] = 1 AND [1] = 5)", "can't begin with a place");
        assertInvalid("doc.items NOT CONTAINS (color = 'red')", "Write NOT (doc.items CONTAINS (..))");
        assertInvalid("doc.items CONTAINS (color = 'red' AND = 5)", "but not on both");
        assertInvalid("doc[*].color = 'red'", "[*] is not supported in doc[*].color");
        assertInvalid("doc.items CONTAINS (\"$x\" = 1)", "begins with $");
        for (String statement : List.of("DELETE FROM %s WHERE id = 'a' AND doc.items[*].color = 'red'", "SELECT FACET(QUERIES(doc.items CONTAINS (a = 1))) FROM %s"))
            assertThatThrownBy(() -> execute(statement)).as(statement).isInstanceOf(InvalidRequestException.class);
    }

    @Test
    public void testWordsOfOneElement() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'items.name, items.parts.name, tags', 'index_analyzer': 'standard'}");
        insert("both", "{\"items\": [{\"name\": \"Red shoe\", \"stock\": 3}, {\"name\": \"blue hat\", \"stock\": 0}], \"tags\": [\"big sale\", \"new\"]}");
        insert("cross", "{\"items\": [{\"name\": \"red hat\", \"stock\": 0}, {\"name\": \"blue shoe\", \"stock\": 3}], \"tags\": [\"big\", \"sale\"]}");
        insert("parts", "{\"items\": [{\"parts\": [{\"name\": \"red lace\", \"n\": 1}, {\"name\": \"sole\", \"n\": 2}]}]}");
        insert("object", "{\"items\": {\"name\": \"red shoe\", \"stock\": 3}, \"tags\": \"big sale\"}");
        insert("none", "{}");
        insert("inner", "{\"items\": [[{\"name\": \"red shoe\", \"stock\": 3}], {\"name\": [[\"red shoe\"]], \"stock\": 3}], \"tags\": [[\"big sale\"]]}");
        allIds = List.of("both", "cross", "parts", "object", "none", "inner");
        beforeAndAfterFlush(() -> {
            assertFinds("doc.items.name : 'red shoe'", "both", "cross", "object");
            assertFinds("doc.items[*].name : 'red shoe'", "both");
            assertFinds("doc.items CONTAINS (name : 'red' AND stock > 0)", "both");
            assertFinds("doc.items CONTAINS (name : 'shoe' AND NOT (name : 'red'))", "cross");
            assertFinds("doc.items CONTAINS (name : 'lace' OR stock = 0)", "both", "cross");
            assertFinds("doc.items CONTAINS (name TOKEN_LIKE 'r%' AND stock = 0)", "cross");
            assertFinds("doc.items[*].name : '\"red shoe\"'", "both");
            assertFinds("doc.items[*].parts CONTAINS (name : 'red' AND n = 1)", "parts");
            assertFinds("doc.items[*].parts CONTAINS (name : 'red' AND n = 2)");
            assertFinds("doc.tags : 'big sale'", "both", "cross", "object");
            assertFinds("doc.tags[*] : 'big sale'", "both");
            assertFinds("doc.tags CONTAINS (: 'big sale')", "both");
            assertFinds("doc.tags CONTAINS (TOKEN_LIKE 'sal%')", "both", "cross");
            assertFinds("doc.tags CONTAINS (TOKEN_LIKE 'sal%' OR TOKEN_FUZZY 'nww'~1)", "both", "cross");
            assertThat(ids("doc.tags CONTAINS (TOKEN_REGEX :pattern)", "sal.")).containsExactlyInAnyOrder("both", "cross");
            assertThat(ids("doc.tags CONTAINS (: :words)", "big sale")).containsExactly("both");
            // the words of an array directly in another one aren't found anywhere
            assertFinds("doc.tags[*][*] : 'big sale'");
            assertFinds("doc.items[*][*].name : 'red shoe'");
            assertFinds("doc.items[*].name[*] : 'red shoe'");
            assertFinds("doc.items[0].parts CONTAINS (name : 'red')", "parts");
            assertFinds("doc.items[1].parts CONTAINS (name : 'red')");
        });
        assertInvalid("doc.items CONTAINS (stock : 'red')", "the path is not in the text_paths");
    }

    /**
     * An element that is an array isn't looked into, whatever the operator is.
     */
    @Test
    public void testStringsInArraysOfArrays() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'pattern_paths': 'tags'}");
        insert("plain", "{\"tags\": [\"sale\", \"new\"], \"items\": [{\"n\": \"sale\"}]}");
        insert("inner", "{\"tags\": [[\"sale\"], \"new\"], \"items\": [{\"n\": [\"sale\"]}]}");
        insert("deep", "{\"tags\": [[[\"sale\"]]], \"items\": [{\"n\": [[\"sale\"]]}]}");
        insert("value", "{\"tags\": \"sale\", \"items\": {\"n\": \"sale\"}}");
        allIds = List.of("plain", "inner", "deep", "value");
        beforeAndAfterFlush(() -> {
            for (String operator : List.of("= 'sale'", "IN ('sale', 'x')", "LIKE 'sale'", "LIKE 's%'", "LIKE '%al%'", "REGEX 'sale'", "REGEX 's.*'", "FUZZY 'sale'~0", "FUZZY 'salt'~1", "BETWEEN 'sale' AND 'sale'", ">= 'sale'"))
            {
                assertFinds("doc.tags[*] " + operator, "plain");
                assertFinds("doc.tags[*][*] " + operator, "inner");
                assertFinds("doc.tags CONTAINS (" + (operator.startsWith("BETWEEN") ? ">= 'sale' AND <= 'sale'" : operator) + ')', "plain");
                boolean looksIntoArrays = !operator.startsWith("BETWEEN") && !operator.startsWith(">");
                assertFinds("doc.tags CONTAINS (= 'x' OR " + (operator.startsWith("BETWEEN") ? "= 'sale'" : operator) + ')', "plain");
                assertFinds("doc.items[*].n " + operator, looksIntoArrays ? new String[]{ "plain", "inner" } : new String[]{ "plain" });
            }
        });
    }

    /**
     * A condition that isn't complete must not be left out, as the statement would then be for all rows.
     */
    @Test
    public void testSyntaxErrors() throws Throwable
    {
        List<String> conditions = new ArrayList<>(List.of("doc.", "doc.n", "doc.n[", "doc.n[0", "doc.n[*", "doc.n[*].", "doc.n 5", "doc.n FOO 5", "doc.n =", "doc.n <", "doc.n :", "doc.n BETWEEN", "doc.n BETWEEN 5", "doc.n BETWEEN 5 AND", "doc.n IS", "doc.n IS 5", "doc.n IS NOT",
                                                          "doc.n IN", "doc.n IN 5", "doc.n IN (", "doc.n NOT", "doc.n NOT IN", "doc.n NOT LIKE", "doc.n LIKE", "doc.n LIKE 'a' ESCAPE", "doc.n FUZZY", "doc.n FUZZY 'a'~", "doc.n TOKEN_LIKE", "doc.n REGEX",
                                                          "doc.n CONTAINS", "doc.n NOT CONTAINS", "doc.n CONTAINS (", "doc.n CONTAINS ()", "doc.n CONTAINS (> 5", "doc.n CONTAINS (x = 1", "doc.n CONTAINS (x = 1 OR)", "doc.n CONTAINS (x BETWEEN 1)", "doc.n CONTAINS (x = 1 y = 2)",
                                                          "doc.n CONTAINS (NOT (x = 1)", "doc.n CONTAINS (x.)", "doc.n[*] BETWEEN 5", "doc.n[*].x IS", "GEO_DISTANCE(doc.n) < 5", "GEO_WITHIN(doc.at)", "collection_count(doc.n", "collection_count(doc.n) =", "NOT (doc.n", "NOT (doc.n = 5", "(doc.n = 5 OR doc.n"));
        List<String> statements = new ArrayList<>(List.of("SELECT id FROM %s WHERE doc.n = 5 ORDER BY doc.", "SELECT id FROM %s WHERE doc.n = 5 ORDER BY doc.n[", "SELECT id FROM %s WHERE doc.n BETWEEN 5 LIMIT 2"));
        for (String condition : conditions)
        {
            statements.add("SELECT id FROM %s WHERE " + condition);
            statements.add("SELECT count(*) FROM %s WHERE votes = 1 AND " + condition);
            statements.add("DELETE FROM %s WHERE id = 'walk' AND " + condition);
            statements.add("UPDATE %s SET note = 'x' WHERE id = 'walk' AND " + condition);
        }
        List<String> accepted = new ArrayList<>();
        for (String statement : statements)
        {
            try
            {
                execute(statement);
                accepted.add(statement);
            }
            catch (Throwable e)
            {
                if (!(e instanceof SyntaxException))
                    accepted.add(statement + ": " + e);
            }
        }
        assertThat(accepted).as(String.join("\n", accepted)).isEmpty();
        assertThat(ids("note = 'x' ALLOW FILTERING")).isEmpty();
        assertRows(execute("SELECT count(*) FROM %s"), row((long) allIds.size()));
    }

    /**
     * After CONTAINS, the parentheses of a type and those of a clause for an element.
     */
    @Test
    public void testValuesWithTypesAndNamedMarkers() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, lists set<frozen<list<int>>>, maps set<frozen<map<text, int>>>, tuples set<frozen<tuple<int, int>>>)");
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "'");
        execute("INSERT INTO %s (id, doc, lists, maps, tuples) VALUES ('a', '{\"v\": [[1, 2], {\"x\": 1}, \"sale\", 7]}', {[1, 2]}, {{'x': 1}}, {(1, 2)})");
        execute("INSERT INTO %s (id, doc, lists, maps, tuples) VALUES ('b', '{\"v\": [[2], {\"x\": 2}, \"old\", 9]}', {[2]}, {{'x': 2}}, {(2, 1)})");
        beforeAndAfterFlush(() -> {
            assertThat(ids("doc.v CONTAINS (list<int>) ?", list(1, 2))).containsExactly("a");
            assertThat(ids("doc.v CONTAINS (frozen<list<int>>) ?", list(1, 2))).containsExactly("a");
            assertThat(ids("doc.v CONTAINS (map<text, int>) ?", map("x", 1))).containsExactly("a");
            assertThat(ids("doc.v NOT CONTAINS (list<int>) ?", list(1, 2))).containsExactly("b");
            assertThat(ids("doc.v NOT CONTAINS (map<text, int>) ?", map("x", 1))).containsExactly("b");
            // the columns have relations of their own
            assertThat(ids("lists CONTAINS (frozen<list<int>>) ? ALLOW FILTERING", list(1, 2))).containsExactly("a");
            assertThat(ids("maps CONTAINS (frozen<map<text, int>>) ? ALLOW FILTERING", map("x", 1))).containsExactly("a");
            assertThat(ids("tuples CONTAINS (frozen<tuple<int, int>>) ? ALLOW FILTERING", tuple(1, 2))).containsExactly("a");
            assertThat(ids("lists NOT CONTAINS (frozen<list<int>>) ? ALLOW FILTERING", list(1, 2))).containsExactly("b");

            assertThat(ids("doc.v CONTAINS (LIKE :pattern)", "sal%")).containsExactly("a");
            assertThat(ids("doc.v CONTAINS (NOT LIKE :pattern AND LIKE :other)", "sal%", "%l%")).containsExactly("b");
            assertThat(ids("doc.v CONTAINS (REGEX :pattern)", "sal.")).containsExactly("a");
            assertThat(ids("doc.v CONTAINS (FUZZY :word)", "sael")).containsExactly("a");
            assertThat(ids("doc.v CONTAINS (IN (list<int>) :numbers)", list(7, 8))).containsExactly("a");
            assertThat(ids("doc.v CONTAINS (BETWEEN (int) :least AND (int) :most)", 6, 8)).containsExactly("a");
            assertThat(ids("doc.v CONTAINS (>= (int) :least AND <= (int) :most)", 6, 8)).containsExactly("a");
        });
        assertThatThrownBy(() -> ids("doc.v CONTAINS (tuple<int, int>) ?", tuple(1, 2))).hasMessageContaining("A document has no values of the type tuple<int, int>");
        for (String condition : List.of("IN :values", "BETWEEN :least AND :most", "CONTAINS :value"))
            QueryProcessor.parseStatement("SELECT id FROM ks.t WHERE doc.v CONTAINS (" + condition + ')');
    }

    /**
     * The text of a condition, as in messages, is one that has the same meaning when it is parsed.
     */
    @Test
    public void testTextOfConditions()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'name, v.name, v'}");
        List<String> operators = List.of("= 1", "= '\"x\" (y)'", "= null", "= true", "= -1.5", "= [1, 'a']", "= {'a': 1, 'b c': [2]}", "!= 1", "< 2", ">= '2'", "BETWEEN 1 AND 2", "IN (1, 'a b')", "NOT IN (1, 2)", "IN (list<int>) ?", "= (text) ?", "= (timestamp) 1700000000000",
                                         "IS NULL", "IS NOT NULL", "IS MISSING", "IS NOT MISSING", "CONTAINS 1", "CONTAINS 'its'", "CONTAINS null", "CONTAINS > 2", "CONTAINS (text) ?", "NOT CONTAINS 1", "CONTAINS {'a': 1}",
                                         "LIKE 'a%'", "NOT LIKE '%b'", "LIKE 'a!%%' ESCAPE '!'", "NOT LIKE 'a!%%' ESCAPE '!'", "REGEX 'a.*'", "RLIKE 'a.*'", "FUZZY 'ab'", "FUZZY 'abc'~1",
                                         "CONTAINS (x = 1)", "CONTAINS (x = 1 AND y > 2)", "CONTAINS (x = 1 OR y > 2)", "CONTAINS (NOT (x = 1))", "CONTAINS (= 1 OR > 5)", "CONTAINS (>= 1 AND < 5)", "CONTAINS (LIKE 'a%')", "CONTAINS (x CONTAINS (y = 1 AND z = 2) AND w = 3)");
        List<String> paths = List.of("doc.a", "doc.\"a b\"", "doc['a b']", "doc.\"q\"\"q\"", "doc.a.b", "doc.a[0]", "doc.a[2].b", "doc['2'].b", "doc.text", "doc.v[*].x", "doc.v[*]", "doc.v[*][*]", "doc.v[*][1]", "doc.v[*][1].x", "doc.v[*].w[*].x", "doc.v[*].\"a b\"", "doc.v[*]['c d']", "doc.v[*].text", "doc.v[*].\"in\"", "doc.v[1][*].x");
        List<String> conditions = new ArrayList<>(List.of("doc.name : 'red shoe'", "doc.v[*].name : '\"red shoe\"'", "doc.v CONTAINS (name : 'red' AND n = 1)", "doc.v[*].name TOKEN_LIKE 'r%'", "doc.v[*].name TOKEN_FUZZY 'red'~1", "doc.v[*] : 'red'",
                                                          "collection_count(doc.v[*].x) = 2", "collection_count(doc.v[*]) = 2", "doc.v CONTAINS (collection_count(x) > 1 AND y = 2)", "GEO_DISTANCE(doc.v[*].at, 'POINT(1 2)') < 5", "GEO_WITHIN_BOX(doc.v[*].at, 'POINT(1 2)', 'POINT(3 4)')",
                                                          "doc.v CONTAINS (x = 1 AND (y = 2 OR NOT (z = 3 AND w[*].n = 4)))", "NOT (doc.v CONTAINS (x = 1))", "doc.v CONTAINS (x.y = 1 AND x[0] = 2 AND \"a b\".c = 3 AND in = 4 AND like LIKE 'a%')",
                                                          "doc.v CONTAINS (w CONTAINS (n = 1) OR w[*].n BETWEEN 2 AND 3)", "(doc.a = 1 OR doc.v[*].x = 2) AND doc.b = 3", "doc.v CONTAINS (x BETWEEN 1 AND 2)", "doc.v CONTAINS (x = 1 OR y BETWEEN 1 AND 2)", "doc.v CONTAINS (x NOT LIKE 'a%')"));
        for (String path : paths)
        {
            for (String operator : operators)
            {
                // two conditions in CONTAINS that begin with a place can't be written
                if (!path.contains("[*][1]") || !operator.startsWith("BETWEEN") && !operator.startsWith("NOT LIKE"))
                    conditions.add(path + ' ' + operator);
            }
        }
        List<String> wrong = new ArrayList<>();
        for (String condition : conditions)
        {
            String text = null;
            try
            {
                text = textOf(condition);
                if (!expressionOf(text).equals(expressionOf(condition)))
                    wrong.add(condition + " -> " + text + " is another one");
            }
            catch (RuntimeException e)
            {
                wrong.add(condition + " -> " + text + ": " + e.getMessage());
            }
        }
        assertThat(wrong).as(String.join("\n", wrong)).isEmpty();
    }

    private String textOf(String condition)
    {
        SelectStatement.RawStatement raw = (SelectStatement.RawStatement) QueryProcessor.parseStatement(formatQuery("SELECT id FROM %s WHERE " + condition.replace("%", "%%")));
        return raw.whereClause.toCQLString();
    }

    /**
     * @return what the index gets for the condition
     */
    private String expressionOf(String condition)
    {
        SelectStatement.RawStatement raw = (SelectStatement.RawStatement) QueryProcessor.parseStatement(formatQuery("SELECT id FROM %s WHERE " + condition.replace("%", "%%")));
        SelectStatement select = raw.prepare(ClientState.forInternalCalls(), UnaryOperator.identity());
        List<ByteBuffer> values = new ArrayList<>();
        for (int i = 0; i < select.getBindVariables().size(); i++)
            values.add(condition.contains("list<int>") ? ListType.getInstance(Int32Type.instance, true).decompose(List.of(1, 2)) : ByteBufferUtil.bytes("a"));
        ReadCommand command = (ReadCommand) select.getQuery(QueryOptions.forInternalCalls(values), 0);
        return UTF8Type.instance.compose(AbstractJsonIndex.expression(command).getValue());
    }

    /**
     * After CONTAINS and a parenthesis comes a type of a value or the name of a member, which can be the same word.
     */
    @Test
    public void testMembersWithNamesOfTypes()
    {
        List<String> names = List.of("text", "date", "int", "timestamp", "key", "in", "like", "is", "not", "Text", "DATE");
        for (String name : names)
            insert(name, "{\"v\": [{\"" + name + "\": 5}, \"" + name + "\"]}");
        for (String name : names)
        {
            String member = Character.isUpperCase(name.charAt(0)) ? '"' + name + '"' : name;
            assertThat(ids("doc.v CONTAINS (" + member + " = 5)")).as(name).containsExactly(name);
            assertThat(ids("doc.v CONTAINS (" + member + " > 4 AND other IS NULL)")).as(name).containsExactly(name);
            assertThat(ids("doc.v[*]." + member + " BETWEEN 5 AND 6")).as(name).containsExactly(name);
            assertThat(ids("doc.v CONTAINS (text) ?", name)).as(name).containsExactly(name);
            assertThat(ids("doc.v CONTAINS (= (text) ?)", name)).as(name).containsExactly(name);
        }
        assertThat(ids("doc.v CONTAINS (text = (int) ? AND date IS MISSING)", 5)).containsExactly("text");
        assertThat(ids("doc.v CONTAINS (text IN (list<int>) ?)", List.of(4, 5))).containsExactly("text");
    }

    /**
     * A caller in the server adds a search to a statement that has none, or other conditions.
     */
    @Test
    public void testSearchOfACaller()
    {
        String expression = "{\"filter\": {\"tags\": \"walk\"}, \"sort\": {\"price\": -1}}";
        for (String where : List.of("", "WHERE doc.price > 1", "WHERE id IN ('walk', 'odd', 'maps')"))
        {
            String statement = formatQuery("SELECT id FROM %s " + where + " LIMIT 5");
            SelectStatement.RawStatement raw = (SelectStatement.RawStatement) QueryProcessor.parseStatement(statement);
            SelectStatement select = raw.withSearch(index, ByteBufferUtil.bytes(expression)).prepare(ClientState.forInternalCalls(), UnaryOperator.identity());
            List<String> ids = new ArrayList<>();
            for (UntypedResultSet.Row row : UntypedResultSet.create(select.executeLocally(QueryState.forInternalCalls(), QueryOptions.DEFAULT).result))
                ids.add(row.getString("id"));
            assertThat(ids).as(where).containsExactly("walk", "odd");
        }
    }

    /**
     * The logs show the paths and operators of the search of a caller with the text of the statement, but no values.
     */
    @Test
    public void testSearchOfACallerInLogs()
    {
        String statement = formatQuery("SELECT id FROM %s LIMIT 5");
        SelectStatement.RawStatement raw = (SelectStatement.RawStatement) QueryProcessor.parseStatement(statement);
        String expression = "{\"filter\": {\"a*/b\": {\"$eq\": {\"secret\": \"hidden\"}}}, \"sort\": {\"price\": -1}}";
        SelectStatement select = raw.withSearch(index, ByteBufferUtil.bytes(expression)).prepare(ClientState.forInternalCalls(), UnaryOperator.identity());

        StorageService.instance.enableAuditLog("InMemoryAuditLogger", null, null, null, null, null, null, null);
        try
        {
            QueryEvents.instance.notifyExecuteSuccess(select, QueryOptions.DEFAULT, QueryState.forInternalCalls(), 1, null);
            assertThat(((InMemoryAuditLogger) AuditLogManager.instance.getLogger()).inMemQueue).extracting(AuditLogEntry::getOperation)
            .containsExactly(statement + " /* expr(" + index + ", 'a* /b' EQ ORDER BY 'price' DESC) */");
        }
        finally
        {
            StorageService.instance.disableAuditLog();
        }

        // the text can still be parsed, and the one of the original has not changed
        assertThat(QueryProcessor.parseStatement(select.getRawCQLStatement())).isInstanceOf(SelectStatement.RawStatement.class);
        assertThat(raw.getRawCQLStatement()).isEqualTo(statement);
        assertThat(RedactionUtil.redactUnparsedCQL(select.getRawCQLStatement())).isEqualTo("SELECT ...");
        // of slow queries
        assertThat(((ReadCommand) select.getQuery(QueryOptions.DEFAULT, 0)).toCQLString(Redaction.REDACT)).contains("expr(" + index + ", 'a*/b' EQ ORDER BY 'price' DESC)");

        // the caller can have a text of its own
        SelectStatement.RawStatement renamed = raw.withSearch(index, ByteBufferUtil.bytes(expression));
        renamed.setRawCQLStatement("SELECT something else");
        assertThat(renamed.prepare(ClientState.forInternalCalls(), UnaryOperator.identity()).getRawCQLStatement()).isEqualTo("SELECT something else");
    }

    @Test
    public void testLogText()
    {
        assertThat(logged("doc.price < 20 AND doc.title : 'river' ORDER BY doc.title, id DESC LIMIT 5")).contains("WHERE expr(" + index + ", AND['price' LT, 'title' TEXT] ORDER BY 'title' NULLS LAST, id DESC) LIMIT 5");
        assertThat(logged("doc.price != 20 ORDER BY doc.title BM25 OF 'river' LIMIT 5")).contains("'price' ").contains("ORDER BY score of 'title') LIMIT 5").doesNotContain("20").doesNotContain("river");
    }

    private String logged(String clauses)
    {
        return parseReadCommand("SELECT id FROM %s WHERE " + clauses).toCQLString(Redaction.REDACT);
    }

    /**
     * Without words all indexes on the column find the same.
     */
    @Test
    public void testSeveralIndexes()
    {
        String options = "CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = ";
        String english = createIndex(options + "{'text_paths': 'title', 'index_analyzer': 'english', 'pattern_paths': 'brand'}");
        String withoutWords = createIndex(options + "{'pattern_paths': 'title'}");
        assertThat(ids("doc.price = 25")).containsExactly("night");
        assertThat(ids("doc.price = 25 AND doc.title LIKE '%rains%'")).containsExactly("night");
        assertThat(ids("(doc.title, doc.summary) : 'river'")).containsExactlyInAnyOrder("walk", "night");
        assertInvalid("doc.title : 'walk'", "can all search these words. Name one of them in included_indexes");
        assertThat(ids("doc.title : 'walk' WITH included_indexes = {" + english + '}')).containsExactly("walk");
        assertThat(ids("doc.title : 'walk' WITH excluded_indexes = {" + english + '}')).isEmpty();
        assertThat(ids("doc.price = 25 WITH included_indexes = {" + withoutWords + '}')).containsExactly("night");
        assertThat(ids("expr(" + english + ", '{}') AND doc.title : 'walk'")).containsExactly("walk");
        assertInvalid("expr(" + withoutWords + ", '{}') AND doc.title : 'walk'", "title");
        // an index with a pattern_path at one path isn't preferred for the words at another
        assertInvalid("doc.title : 'river' AND doc.brand LIKE '%a%' WITH excluded_indexes = {" + withoutWords + '}', "can all search these words. Name one of them in included_indexes");
        assertInvalid("expr(" + index + ", '{}') AND doc.price = 25 WITH excluded_indexes = {" + index + '}', "is in excluded_indexes");
        assertInvalid("expr(" + index + ", '{}') WITH excluded_indexes = {" + index + '}', "is in excluded_indexes");
        assertInvalid("doc.price = 25 WITH excluded_indexes = {" + index + ", " + english + ", " + withoutWords + '}', "need a JSON index on this column");
    }

    @Test
    public void testRefused() throws Throwable
    {
        // of what is written, and not of its form for the index
        for (String condition : List.of("doc.title TOKEN_LIKE ''", "doc.title REGEX '(?i)river'"))
            assertThatThrownBy(() -> ids(condition)).as(condition).isInstanceOf(InvalidRequestException.class).hasMessageContaining(index).hasMessageNotContaining("$");
        assertThatThrownBy(() -> execute("SELECT doc.title FROM %s")).hasMessageContaining("can only be used in WHERE and ORDER BY");
        assertThatThrownBy(() -> execute("SELECT id FROM %s ORDER BY doc.title BM25 OF 'river'")).hasMessageContaining("needs a LIMIT of at most 1000 rows");
        assertInvalid("doc.\"_id\" = 'walk'", "Use a condition on the key column");
        assertInvalid("doc.\"$x\" = 1", "begins with $");
        assertInvalid("doc.tags[00] = 1", "Invalid place [00]");
        assertInvalid("doc.tags[-1] = 1", "Invalid place [-1]");
        assertInvalid("doc.price = 18014398509481985.1", "has more digits");
        assertInvalid("doc.price < ['a']", "only a value that has an order");
        assertInvalid("doc.price = 0xCAFE", "A document has no value like 0xCAFE");
        assertInvalid("doc.price = (date) '2025-01-01'", "A document has no values of the type date");
        assertInvalid("doc.price = {1, 2}", "A document has no sets like {1, 2}");
        assertInvalid("doc.price = {1: 2}", "must be a name between quotes");
        assertInvalid("doc.body : 'x'", "the path is not in the text_paths");
        assertInvalid("votes.x = 1", "votes.x is not supported in this place, as votes is a regular column of the type int");
        for (String statement : List.of("UPDATE %s SET votes = 1 WHERE doc.price = 1", "DELETE FROM %s WHERE doc.price = 1"))
            assertThatThrownBy(() -> execute(statement)).as(statement).hasMessageContaining("ocument path");
        for (String statement : List.of("DELETE FROM %s WHERE id = 'a' AND NOT (doc.price = 1)", "SELECT id FROM %s WHERE NOT (m['k'] = 1)"))
            assertThatThrownBy(() -> execute(statement)).as(statement).hasMessageContaining("NOT is not supported in").hasMessageContaining("of a SELECT on paths of a text column");
        assertInvalid("doc.title LIKE '%' ESCAPE 'xx'", "The escape must be one character");
        assertInvalid("doc.title LIKE '' ESCAPE 'xx'", "The escape must be one character");
        for (String condition : List.of("TOKEN_LIKE 'x%'", "TOKEN_REGEX 'x.*'", "TOKEN_FUZZY 'x'~1"))
            assertInvalid("expr(" + index + ", '{}') AND doc['title,summary'] " + condition, "at a path with a comma");
        assertInvalid("(doc.title, note.title) : 'river'", "documents of one column");
        for (String statement : List.of("SELECT FACET(doc.author.name) FROM %s", "SELECT id FROM %s LIMIT 5 FACET BY doc.author.name"))
            assertThatThrownBy(() -> execute(statement)).as(statement).hasMessageContaining("only be used in WHERE and ORDER BY");
        assertThatThrownBy(() -> execute("SELECT FACET(votes) FROM %s ORDER BY doc.price")).hasMessageContaining("ORDER BY is not supported with SELECT FACET");
        for (String condition : List.of("votes > 0 AND NOT (doc.price = 1)", "NOT (doc.price = 1)", "doc.title NOT LIKE 'a%%'", "doc.price = 1"))
            assertThatThrownBy(() -> execute("SELECT FACET(QUERIES(" + condition + ")) FROM %s")).as(condition).isInstanceOf(InvalidRequestException.class);
        // an entry of a map is written the same way
        execute("INSERT INTO %s (id, m) VALUES ('map', {'k': 1})");
        assertThat(ids("m['k'] = 1 ALLOW FILTERING")).containsExactly("map");
        assertThat(ids("m[?] = ? ALLOW FILTERING", "k", 1)).containsExactly("map");
    }

    /**
     * Elements and fields of other columns are written as paths of a document, but their errors are about the type of the column.
     */
    @Test
    public void testElementsAndFieldsOfOtherColumns() throws Throwable
    {
        String udt = createType("CREATE TYPE %s (f text)");
        createTable("CREATE TABLE %s (id text, c text, m map<text, text>, l list<text>, s set<text>, t tuple<int, text>, u " + udt + ", v vector<float, 2>, n int, PRIMARY KEY (id, c))");
        execute("INSERT INTO %s (id, c, m) VALUES ('a', 'x', {'k': 'b'})");
        for (String place : List.of("m['k']", "l[0]", "s['a']", "t[0]", "u.f", "v[0]", "n[0]", "c.f", "c['a']"))
        {
            for (String condition : List.of(" = 'a'", " : 'a'", " > 'a'", " IN ('a')", " IS NULL", " LIKE 'a%%'", " FUZZY 'a'~1", " IS MISSING"))
            {
                assertDoesNotNameDocuments("SELECT id FROM %s WHERE " + place + condition);
                assertDoesNotNameDocuments("DELETE FROM %s WHERE id = 'a' AND c = 'x' AND " + place + condition);
            }
            for (String order : List.of(place, place + " BM25 OF 'a'", "(" + place + ", " + place + ") BM25 OF 'a'", "GEO_DISTANCE(" + place + ", (1, 2))"))
                assertDoesNotNameDocuments("SELECT id FROM %s ORDER BY " + order + " LIMIT 2");
            assertDoesNotNameDocuments("SELECT FACET(QUERIES(" + place + " LIKE 'a')) FROM %s");
        }
        assertInvalid("l[0] = 'a'", "Indexes on list entries");
        for (String place : List.of("s['a']", "t[0]", "n[0]", "c['a']"))
            assertInvalid(place + " = 'a'", "cannot be used as a map");
        assertInvalid("m['k'] LIKE 'a%%'", "relations are supported on map entries");
        assertInvalid("u.f = 'a'", "u.f is not supported in this place, as u is a regular column of the type");
        assertInvalid("c.f = 'a'", "c is a clustering column of the type text");
        for (String place : List.of("m['k'].f", "u.f.g", "c.f"))
            assertDoesNotNameDocuments("SELECT " + place + " FROM %s");
        // the same as two comparisons
        assertThat(ids("m['k'] BETWEEN 'a' AND 'c' ALLOW FILTERING")).containsExactly("a");
        assertThat(ids("m['k'] BETWEEN 'c' AND 'd' ALLOW FILTERING")).isEmpty();
    }

    private void assertDoesNotNameDocuments(String statement)
    {
        assertThatThrownBy(() -> execute(statement)).as(statement).isInstanceOf(InvalidRequestException.class).satisfies(e -> assertThat(e.getMessage()).doesNotContainIgnoringCase("document").doesNotContain("JSON"));
    }

    @Test
    public void testGeo() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, votes int)");
        createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + '\'');
        insert("ams", "{\"title\": \"Amsterdam\", \"price\": 10, \"place\": {\"lat\": 52.3731, \"lon\": 4.8932}}");
        insert("utrecht", "{\"title\": \"Utrecht\", \"price\": 20, \"place\": {\"type\": \"Point\", \"coordinates\": [5.1214, 52.0907]}}");
        insert("paris", "{\"title\": \"Paris\", \"price\": 30, \"place\": {\"type\": \"Point\", \"coordinates\": [2.2945, 48.8584, 35]}}");
        insert("tour", "{\"title\": \"Tour\", \"price\": 40, \"place\": [{\"lat\": 52.3731, \"lon\": 4.8932}, {\"type\": \"Point\", \"coordinates\": [178.4419, -18.1416]}]}");
        insert("apia", "{\"title\": \"Apia\", \"price\": 50, \"place\": {\"lat\": -13.8333, \"lon\": -171.7667}}");
        insert("wrong", "{\"title\": \"Wrong\", \"price\": 60, \"place\": {\"lat\": 95, \"lon\": 4.8932}}");
        insert("text", "{\"title\": \"Text\", \"price\": 70, \"place\": \"here\"}");
        insert("null", "{\"title\": \"Null\", \"price\": 80, \"place\": null}");
        insert("missing", "{\"title\": \"Missing\", \"price\": 90}");
        allIds = List.of("ams", "utrecht", "paris", "tour", "apia", "wrong", "text", "null", "missing");

        String amsterdam = "'POINT(4.8932 52.3731)'";
        double toUtrecht = GeoUtils.distance(4.8932, 52.3731, 5.1214, 52.0907);

        beforeAndAfterFlush(() -> {
            assertFinds("GEO_DISTANCE(doc.place, " + amsterdam + ") < 50000", "ams", "utrecht", "tour");
            assertFinds("GEO_DISTANCE(doc.place, " + amsterdam + ") <= " + toUtrecht, "ams", "utrecht", "tour");
            assertFinds("GEO_DISTANCE(doc.place, " + amsterdam + ") < " + toUtrecht, "ams", "tour");
            assertFinds("GEO_DISTANCE(doc.place, " + amsterdam + ") <= 0", "ams", "tour");
            assertFinds("GEO_DISTANCE(doc.place, " + amsterdam + ") < 0");
            assertFinds("GEO_DISTANCE(doc.place, 'POINT(180 -16)') < 1000000", "tour", "apia");
            assertFinds("GEO_DISTANCE(doc.place[1], 'POINT(178.4419 -18.1416)') <= 0", "tour");

            assertFinds("GEO_WITHIN(doc.place, 'POLYGON((4 51, 6 51, 6 53, 4 53, 4 51))')", "ams", "utrecht", "tour");
            assertFinds("GEO_WITHIN(doc.place, 'POLYGON((4 51, 6 51, 6 53, 4 53, 4 51), (4.5 52.2, 4.5 52.5, 5 52.5, 5 52.2, 4.5 52.2))')", "utrecht");

            assertFinds("GEO_WITHIN_BOX(doc.place, 'POINT(2 48)', 'POINT(5 53)')", "ams", "paris", "tour");
            assertFinds("GEO_WITHIN_BOX(doc.place, 'POINT(170 -20)', 'POINT(-170 0)')", "tour", "apia");

            // combinations with AND, OR, NOT and other path conditions
            assertFinds("GEO_DISTANCE(doc.place, " + amsterdam + ") < 50000 AND doc.price <= 20", "ams", "utrecht");
            assertFinds("(GEO_DISTANCE(doc.place, " + amsterdam + ") <= 0 OR doc.title = 'Apia')", "ams", "tour", "apia");
            assertFinds("NOT (GEO_DISTANCE(doc.place, " + amsterdam + ") < 50000 OR doc.price > 50)", "paris", "apia");
            assertFinds("NOT (doc.price > 50 OR GEO_WITHIN_BOX(doc.place, 'POINT(4 51)', 'POINT(6 53)'))", "paris", "apia");
            assertFinds("GEO_WITHIN_BOX(doc.place, 'POINT(4 51)', 'POINT(6 53)') AND GEO_DISTANCE(doc.place, 'POINT(178.4419 -18.1416)') < 1000", "tour");
        });

        // markers need no cast
        ByteBuffer point = PointType.instance.fromString("POINT(4.8932 52.3731)");
        ByteBuffer sw = PointType.instance.fromString("POINT(2 48)");
        ByteBuffer ne = PointType.instance.fromString("POINT(5 53)");
        ByteBuffer polygon = PolygonType.instance.fromString("POLYGON((4 51, 6 51, 6 53, 4 53, 4 51))");
        assertThat(ids("GEO_DISTANCE(doc.place, ?) < ?", point, toUtrecht)).containsExactlyInAnyOrder("ams", "tour");
        assertThat(ids("GEO_DISTANCE(doc.place, ?) <= ?", point, toUtrecht)).containsExactlyInAnyOrder("ams", "utrecht", "tour");
        assertThat(ids("GEO_DISTANCE(doc.place, geo_point(?, ?)) <= ?", 4.8932, 52.3731, 0.0)).containsExactlyInAnyOrder("ams", "tour");
        assertThat(ids("GEO_WITHIN(doc.place, ?)", polygon)).containsExactlyInAnyOrder("ams", "utrecht", "tour");
        assertThat(ids("GEO_WITHIN_BOX(doc.place, ?, ?)", sw, ne)).containsExactlyInAnyOrder("ams", "paris", "tour");

        // null, unset, empty and impossible arguments name the path and not $geoWithin
        assertGeoError("GEO_DISTANCE(doc.place, null) < 10", "doc.place", "Invalid null value");
        assertGeoError("GEO_DISTANCE(doc.place, ?) < 10", "doc.place", "Invalid null value", (Object) null);
        assertGeoError("GEO_DISTANCE(doc.place, ?) < ?", "doc.place", "Invalid unset value", point, unset());
        assertGeoError("GEO_DISTANCE(doc.place, ?) < ?", "doc.place", "Invalid empty value", point, ByteBuffer.allocate(0));
        assertGeoError("GEO_WITHIN(doc.place, ?)", "doc.place", "Invalid null value", (Object) null);
        assertGeoError("GEO_WITHIN_BOX(doc.place, ?, ?)", "doc.place", "Invalid unset value", sw, unset());
        assertGeoError("GEO_DISTANCE(doc.place, 'POINT(0 95)') < 10", "doc.place", "latitude 95.0");
        assertGeoError("GEO_DISTANCE(doc.place, 'POINT(0 0)') < -1", "doc.place", "got -1.0");
        assertGeoError("GEO_DISTANCE(doc.place, 'POINT(0 0)') < NaN", "doc.place", "got NaN");
        assertGeoError("GEO_DISTANCE(doc.place, 'POINT(0 0)') < Infinity", "doc.place", "got Infinity");
        assertGeoError("GEO_WITHIN_BOX(doc.place, 'POINT(0 2)', 'POINT(1 1)')", "doc.place", "southwest");
        assertGeoError("GEO_WITHIN_BOX(doc.place, 'POINT(0 0)', 'POINT(181 0)')", "doc.place", "longitude 181.0");
        assertGeoError("GEO_WITHIN(doc.place, 'POLYGON((170 0, -170 0, -170 10, 170 10, 170 0))')", "doc.place", "spans more than 180 degrees");
        assertGeoError("GEO_WITHIN(doc.place, 'POLYGON((0 0, 1 0, 1 95, 0 0))')", "doc.place", "between -90 and 90");
        assertGeoError("GEO_WITHIN(doc.place, 'POLYGON EMPTY')", "doc.place", "must not be empty");
        assertGeoError("GEO_WITHIN(doc.place, 'POLYGON M ((0 0 1, 1 0 1, 1 1 1, 0 0 1))')", "doc.place", "without measures");

        // disallowed operators and unsupported functions are invalid requests, not syntax errors
        for (String op : List.of(">", ">=", "=", "!=", ":"))
            assertThatThrownBy(() -> ids("GEO_DISTANCE(doc.place, " + amsterdam + ") " + op + " 10"))
            .as(op).isInstanceOf(InvalidRequestException.class).hasMessageContaining("cannot be used with the GEO_DISTANCE function");
        assertThatThrownBy(() -> ids("NOT (GEO_DISTANCE(doc.place, " + amsterdam + ") > 10)"))
        .isInstanceOf(InvalidRequestException.class).hasMessageContaining("cannot be used with the GEO_DISTANCE function");
        assertThatThrownBy(() -> ids("GEO_INTERSECTS(doc.place, 'POLYGON((0 0, 1 0, 1 1, 0 0))')"))
        .isInstanceOf(InvalidRequestException.class).hasMessage("GEO_INTERSECTS is not supported on document paths");
        assertThatThrownBy(() -> ids("GEO_CONTAINS(doc.place, 'POINT(0 0)')"))
        .isInstanceOf(InvalidRequestException.class).hasMessage("GEO_CONTAINS is not supported on document paths");
        assertThatThrownBy(() -> execute("SELECT id FROM %s ORDER BY GEO_DISTANCE(doc.place, 'POINT(0 0)') LIMIT 5"))
        .isInstanceOf(InvalidRequestException.class).hasMessage("ORDER BY GEO_DISTANCE is not supported on document paths");
        assertThatThrownBy(() -> execute("SELECT id FROM %s WHERE doc.price > 0 ORDER BY GEO_DISTANCE(doc.place, 'POINT(0 0)') LIMIT 5"))
        .isInstanceOf(InvalidRequestException.class).hasMessage("ORDER BY GEO_DISTANCE is not supported on document paths");
        assertInvalid("GEO_DISTANCE(doc.place, " + amsterdam + ") < 10 OR votes = 1", "votes = 1 can't be in an OR or a NOT with a condition on a document path");
        assertThatThrownBy(() -> execute("DELETE FROM %s WHERE GEO_DISTANCE(doc.place, 'POINT(0 0)') < 10"))
        .isInstanceOf(InvalidRequestException.class).hasMessageContaining("Document paths");
    }

    private void assertGeoError(String clauses, String path, String detail, Object... values)
    {
        assertThatThrownBy(() -> ids(clauses, values))
        .as(clauses)
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining(path)
        .hasMessageContaining(detail)
        .hasMessageNotContaining("$geoWithin");
    }

    @Test
    public void testGeoMatchesPointColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, loc 'PointType')");
        createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + '\'');
        createIndex("CREATE CUSTOM INDEX ON %s (loc) USING 'StorageAttachedIndex'");

        String insert = "INSERT INTO %s (id, doc, loc) VALUES (?, ?, ?)";
        execute(insert, "ams", "{\"place\": {\"lat\": 52.3731, \"lon\": 4.8932}}", PointType.instance.fromString("POINT(4.8932 52.3731)"));
        execute(insert, "utrecht", "{\"place\": {\"type\": \"Point\", \"coordinates\": [5.1214, 52.0907]}}", PointType.instance.fromString("POINT(5.1214 52.0907)"));
        execute(insert, "paris", "{\"place\": {\"lat\": 48.8584, \"lon\": 2.2945}}", PointType.instance.fromString("POINT(2.2945 48.8584)"));
        execute(insert, "suva", "{\"place\": {\"type\": \"Point\", \"coordinates\": [178.4419, -18.1416]}}", PointType.instance.fromString("POINT(178.4419 -18.1416)"));
        execute(insert, "apia", "{\"place\": {\"lat\": -13.8333, \"lon\": -171.7667}}", PointType.instance.fromString("POINT(-171.7667 -13.8333)"));
        execute(insert, "dateline", "{\"place\": {\"lat\": 5, \"lon\": 180}}", PointType.instance.fromString("POINT(180 5)"));
        execute(insert, "pole", "{\"place\": {\"type\": \"Point\", \"coordinates\": [77, 90]}}", PointType.instance.fromString("POINT(77 90)"));
        execute("INSERT INTO %s (id, doc) VALUES ('none', '{}')");

        double toUtrecht = GeoUtils.distance(4.8932, 52.3731, 5.1214, 52.0907);
        List<String> templates = List.of(
        "GEO_DISTANCE(%s, 'POINT(4.8932 52.3731)') < 50000",
        "GEO_DISTANCE(%s, 'POINT(4.8932 52.3731)') <= " + toUtrecht,
        "GEO_DISTANCE(%s, 'POINT(4.8932 52.3731)') < " + toUtrecht,
        "GEO_DISTANCE(%s, 'POINT(4.8932 52.3731)') <= 0",
        "GEO_DISTANCE(%s, 'POINT(4.8932 52.3731)') < 0",
        "GEO_DISTANCE(%s, 'POINT(-180 5)') < 1000",
        "GEO_DISTANCE(%s, 'POINT(0 89.9)') < 20000",
        "GEO_WITHIN_BOX(%s, 'POINT(2 48)', 'POINT(5 53)')",
        "GEO_WITHIN_BOX(%s, 'POINT(170 -20)', 'POINT(-170 10)')",
        "GEO_WITHIN_BOX(%s, 'POINT(-180 -90)', 'POINT(-170 10)')",
        "GEO_WITHIN_BOX(%s, 'POINT(-180 -90)', 'POINT(180 90)')",
        "GEO_WITHIN(%s, 'POLYGON((4 51, 6 51, 6 53, 4 53, 4 51))')",
        "GEO_WITHIN(%s, 'POLYGON((4 51, 6 51, 6 53, 4 53, 4 51), (4.5 52.2, 4.5 52.5, 5 52.5, 5 52.2, 4.5 52.2))')",
        "GEO_WITHIN(%s, 'POLYGON((-180 -90, 180 -90, 180 90, -180 90, -180 -90))')"
        );

        beforeAndAfterFlush(() -> {
            for (String template : templates)
            {
                String onPath = String.format(template, "doc.place");
                String onColumn = String.format(template, "loc");
                assertThat(ids(onPath)).as(onPath).containsExactlyInAnyOrderElementsOf(ids(onColumn));
                assertThat(ids("NOT (" + onPath + ')')).as("NOT (" + onPath + ')').containsExactlyInAnyOrderElementsOf(ids("NOT (" + onColumn + ')'));
            }
            String acrossDateLine = "GEO_WITHIN(%1$s, 'POLYGON((170 -20, 180 -20, 180 0, 170 0, 170 -20))') OR " +
                                    "GEO_WITHIN(%1$s, 'POLYGON((-180 -20, -170 -20, -170 0, -180 0, -180 -20))')";
            assertThat(ids(String.format(acrossDateLine, "doc.place")))
            .containsExactlyInAnyOrderElementsOf(ids(String.format(acrossDateLine, "loc")));
        });
    }
}
