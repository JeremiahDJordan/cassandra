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

package org.apache.cassandra.index.json.search;

import java.util.List;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.exceptions.InvalidQueryException;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.JsonCQLTester;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.ScanningJsonIndex;
import org.apache.cassandra.metrics.AllRequestsMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The texts for the client when a search is too expensive.
 */
public class ExpensiveSearchTest extends JsonCQLTester
{
    private static final int LIMIT = 100_000;
    private static final String CONDITION = ". Another condition in the filter helps as well.";

    private String index;

    /** The coordinator needs a ring. */
    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
    }

    @After
    public void resetSteps()
    {
        ScanningJsonIndex.steps = 0;
    }

    private void createTableWithIndex()
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + ScanningJsonIndex.class.getName() +
                            "' WITH OPTIONS = {'text_paths': 'title, brand, attr.*', 'pattern_paths': 'code'}");
        execute("INSERT INTO %s (id, doc) VALUES ('secret', '{\"title\": \"hidden shoes\", \"code\": \"hidden\", \"tenant\": 1}')");
    }

    /**
     * @param kinds of the causes, in the text for logs
     * @param text all of what the client gets after the first sentence
     */
    private void assertRefused(String expression, String kinds, String text)
    {
        assertRefused(expression, "", kinds, text);
        assertRefused(expression, "id = 'secret' AND ", kinds, text);
        assertRefused(expression, "id IN ('secret', 'other') AND ", kinds, text);
    }

    private void assertRefused(String expression, String restriction, String kinds, String text)
    {
        String where = expression.startsWith("{") ? "expr(" + index + ", '" + expression + "')" : expression;
        String select = String.format("SELECT id FROM %s.%s WHERE %s%s", KEYSPACE, currentTable(), restriction, where.contains(" LIMIT ") ? where : where + " LIMIT 10");
        String start = "The search on index " + index + " is too expensive.";
        AllRequestsMetrics metrics = ClientRequestsMetricsProvider.instance.metrics(KEYSPACE).allRequestsMetrics;
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, LIMIT))
        {
            ScanningJsonIndex.steps = 2 * LIMIT;
            assertThatThrownBy(() -> QueryProcessor.process(select, ConsistencyLevel.ONE)).as(expression).isInstanceOfSatisfying(ExpensiveSearch.class, refused -> {
                assertThat(refused.getMessage()).isEqualTo(start + ' ' + text);
                assertThat(refused.getRedactedMessage()).isEqualTo(kinds.isEmpty() ? start : start + " Possible causes: " + kinds);
            });

            long failures = metrics.failures.getCount();
            long invalid = metrics.invalid.getCount();
            assertThatThrownBy(() -> sessionNet().execute(select)).as(expression).isInstanceOf(InvalidQueryException.class).hasMessage(start + ' ' + text);
            assertThat(metrics.failures.getCount()).isEqualTo(failures + 1);
            assertThat(metrics.invalid.getCount()).isEqualTo(invalid);
            ScanningJsonIndex.steps = 0;
        }
        assertThat(QueryProcessor.process(select, ConsistencyLevel.ONE).size()).isLessThanOrEqualTo(1);
    }

    private void assertInternalRefused(String expression, String kinds, String text)
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, LIMIT))
        {
            ScanningJsonIndex.steps = 2 * LIMIT;
            String start = "The search on index " + index + " is too expensive.";
            assertThatThrownBy(() -> executeSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 10", expression))
            .isInstanceOfSatisfying(ExpensiveSearch.class, refused -> {
                assertThat(refused.getMessage()).isEqualTo(start + ' ' + text);
                assertThat(refused.getRedactedMessage()).isEqualTo(start + " Possible causes: " + kinds);
            });
        }
        finally
        {
            ScanningJsonIndex.steps = 0;
        }
    }

    @Test
    public void testPatternsOfTheFilter()
    {
        createTableWithIndex();
        String like = "The pattern '%s' at '%s' may have to be compared with too many strings. Give it more letters in a row, best at its beginning";
        String negated = "To know that a document doesn't match the %s '%s' at '%s', it has to be read";
        String option = ". To have '%s' in the pattern_paths of the index helps";
        assertRefused("doc.sku LIKE '%4410%'", "a pattern", String.format(like, "%4410%", "sku") + String.format(option, "sku") + CONDITION);
        assertRefused("doc.tenant = 1 AND (NOT (doc.sku LIKE '%4410%') OR doc.tenant = 2)", "a pattern", String.format(negated, "pattern", "%4410%", "sku") + CONDITION);
        assertRefused("doc.code LIKE '%4410%'", "a pattern", String.format(like, "%4410%", "code") + CONDITION);
        assertRefused("doc.sku LIKE '4%'", "a pattern", String.format(like, "4%", "sku") + CONDITION);
        assertRefused("doc.sku LIKE '%44%'", "a pattern", String.format(like, "%44%", "sku") + CONDITION);
        String fuzzy = "The fuzzy text 'shoos' at '%s' may have to be compared with too many strings. Allow fewer edits";
        assertRefused("doc.sku FUZZY 'shoos'", "a fuzzy text", String.format(fuzzy, "sku") + CONDITION);
        assertRefused("doc.code FUZZY 'shoos'", "a fuzzy text", String.format(fuzzy, "code") + CONDITION);
        assertRefused("NOT (doc.code FUZZY 'shoos'~1)", "a fuzzy text", String.format(negated, "fuzzy text", "shoos", "code") + CONDITION);
        String regexp = "The regular expression '%s' at '%s' may have to be compared with too many strings. Give it more letters in a row, best at its beginning";
        assertRefused("doc.sku REGEX '.*4410.*'", "a regular expression", String.format(regexp, ".*4410.*", "sku") + String.format(option, "sku") + CONDITION);
        assertRefused("NOT (doc.sku REGEX '.*4410.*')", "a regular expression", String.format(negated, "regular expression", ".*4410.*", "sku") + CONDITION);
        // the beginning of a long value
        assertRefused("doc.code LIKE '" + "x".repeat(900) + "%'", "a pattern", String.format(like, "x".repeat(200) + "...", "code") + CONDITION);
    }

    @Test
    public void testRangeOfElements()
    {
        createTableWithIndex();
        String text = "The arrays with an element in the range at 'code' may be too many. Make the range narrower" + CONDITION;
        assertRefused("doc.code CONTAINS > 1", "a range of elements", text);
        assertRefused("NOT (doc.code CONTAINS > 1)", "a range of elements", text);
    }

    @Test
    public void testPositionsInArrays()
    {
        createTableWithIndex();
        String later = "The documents with such an element at '%s' may be too many, as each is read to know its place" + CONDITION;
        assertRefused("doc.items[2].price > 1", "a position in an array", String.format(later, "items[2].price"));
        assertRefused("NOT (doc.items[2]['1'] LIKE 'a%')", "a position in an array", String.format(later, "items[2]['1']"));
        String like = "The pattern '%%4410%%' at '%s' may have to be compared with too many strings. Give it more letters in a row, best at its beginning";
        assertRefused("doc.code[0] LIKE '%4410%'", "a pattern", String.format(like, "code[0]") + CONDITION);
        assertRefused("doc.items[0].sku LIKE '%4410%'", "a pattern", String.format(like, "items[0].sku") + ". To have 'items.sku' in the pattern_paths of the index helps" + CONDITION);
    }

    @Test
    public void testConditionsOnOneElement()
    {
        createTableWithIndex();
        String conditions = "The documents where some elements at '%s' meet the conditions may be too many, as each is read to find one element that meets them all" + CONDITION;
        assertRefused("doc.items CONTAINS (color = 'red' AND stock > 0)", "conditions on one element", String.format(conditions, "items"));
        assertRefused("doc.items[*].sizes CONTAINS (n = 1 AND stock > 0)", "conditions on one element", String.format(conditions, "items[*].sizes"));
        String lacks = "To know whether an element at '%s' lacks a value, the document has to be read" + CONDITION;
        for (String condition : List.of("doc.items[*].color IS NULL", "doc.items[*].color != 'red'", "NOT (doc.items[*].color = 'red')", "doc.items CONTAINS (n = 1 AND NOT (color = 'red'))"))
            assertRefused(condition, "elements without a value", String.format(lacks, "items"));
        assertRefused("doc.items[*].sku LIKE '%4410%'", "a pattern",
                      "The pattern '%4410%' at 'items[*].sku' may have to be compared with too many strings. Give it more letters in a row, best at its beginning" +
                      ". To have 'items.sku' in the pattern_paths of the index helps" + CONDITION);
    }

    /**
     * An order goes through the rows that the filter leaves out as well.
     */
    @Test
    public void testOrderByAPath()
    {
        createTableWithIndex();
        assertRefused("doc.tenant = 2 ORDER BY doc.address.city DESC", "order by a path",
                      "The order by 'address.city' may go through many rows that the filter leaves out" + CONDITION);
        assertRefused("doc.code LIKE '%4410%' ORDER BY doc.price", "a pattern, order by a path",
                      "The pattern '%4410%' at 'code' may have to be compared with too many strings. Give it more letters in a row, best at its beginning. " +
                      "The order by 'price' may go through many rows that the filter leaves out" + CONDITION);
        assertRefused("{\"sort\": {\"price\": 1}}", "", CONDITION.substring(2));
    }

    @Test
    public void testWordsOfTheFilter()
    {
        createTableWithIndex();
        assertRefused("{\"query\":{\"bool\":{\"filter\":{\"multi_match\":{\"query\":\"red sho\",\"fields\":[\"title\",\"brand\"],\"type\":\"best_fields_per_word\",\"prefix\":true}}}}}", "the start of a word",
                      "The words that begin with 'sho' at 'title,brand' may be too many. Give more letters" + CONDITION);
        assertRefused("doc.title TOKEN_LIKE '%hoe%'", "a pattern of a word",
                      "The words like '%hoe%' at 'title' may be too many. Give more letters, best at the beginning" + CONDITION);
        assertInternalRefused("{\"filter\": {\"title, attr.color\": {\"$match\": {\"like\": \"%\"}}}}", "any word", "The rows with a word at 'title, attr.color' may be too many" + CONDITION);
        assertRefused("expr(" + index + ", '{}') ORDER BY (doc.attr.color, doc.attr.\"a.b\") BM25 OF 'red'", "frequent words",
                      "The search for 'red' at 'attr.color, attr.a&.b' may find too many rows. Add a rarer word.");
        assertRefused("doc.title TOKEN_LIKE '%'", "any word", "The rows with a word at 'title' may be too many" + CONDITION);
        assertRefused("{\"query\":{\"bool\":{\"filter\":{\"match\":{\"title\":{\"query\":\"shoos\",\"fuzziness\":1}}}}}}", "a fuzzy word",
                      "The words near to 'shoos' at 'title' may be too many. Allow fewer edits, or give a longer prefix_length" + CONDITION);
        assertRefused("doc.title : 'shoes red'", "frequent words", "The search for 'red', 'shoes' at 'title' may find too many rows. Add a rarer word" + CONDITION);
        assertRefused("{\"filter\": {\"tenant\": 1}}", "", "Another condition in the filter helps as well.");
    }

    /**
     * The rows of the first page are found before the search gets too expensive.
     */
    @Test
    public void testLaterPageOfNamedPartitions()
    {
        createTable("CREATE TABLE %s (k int, c int, doc text, PRIMARY KEY (k, c))");
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + ScanningJsonIndex.class.getName() + '\'');
        for (int k = 0; k < 2; k++)
        {
            for (int c = 0; c < 2; c++)
                execute("INSERT INTO %s (k, c, doc) VALUES (?, ?, '{\"tenant\": 1}')", k, c);
        }
        for (String restriction : new String[]{ "k = 0", "k IN (0, 1)" })
        {
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, LIMIT))
            {
                ResultSet rows = executeNetWithPaging("SELECT c FROM %s WHERE " + restriction + " AND expr(" + index + ", '{\"filter\": {\"tenant\": 1}}')", 1);
                assertThat(rows.one().getInt(0)).isZero();
                ScanningJsonIndex.steps = 2 * LIMIT;
                assertThatThrownBy(rows::one).as(restriction).isInstanceOf(InvalidQueryException.class)
                                             .hasMessage("The search on index " + index + " is too expensive. Another condition in the filter helps as well.");
                ScanningJsonIndex.steps = 0;
            }
        }
    }

    /**
     * The words are looked for before the filter is, which can't help then.
     */
    @Test
    public void testWordsOfTheSort()
    {
        createTableWithIndex();
        String sort = "doc.sku LIKE '%4410%' ORDER BY (doc.brand, doc.title^2) BM25 OF ";
        assertRefused(sort + "'red sho' LIMIT 10 WITH bm25_options = {'prefix': 'true'}", "the start of a word", "The words that begin with 'sho' at 'brand, title' may be too many. Give more letters.");
        assertRefused(sort + "'shoos' LIMIT 10 WITH bm25_options = {'fuzziness': 'AUTO'}", "a fuzzy word", "The words near to 'shoos' at 'brand, title' may be too many. Allow fewer edits, or give a longer prefix_length.");
        assertRefused(sort + "'a1 b1 c1 d1'", "frequent words", "The search for 'a1', 'b1', 'c1' and other words at 'brand, title' may find too many rows. Add a rarer word.");
    }
}
