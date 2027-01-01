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

package org.apache.cassandra.index.json;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;

import org.junit.Test;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.matcher.JsonMatcher;
import org.apache.cassandra.index.json.matcher.MatchedDocument;
import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.query.SearchWriter;
import org.apache.cassandra.index.json.query.SortOrder;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.TextDocument;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.index.json.text.TextScorer;
import org.apache.cassandra.index.json.text.TextStatistics;
import org.apache.cassandra.index.json.text.Texts;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.service.reads.sorted.SortedPlace;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class JsonExpressionTest extends JsonCQLTester
{
    private static final long NOW = 1_000;

    private String index;

    private JsonExpression expression(String text)
    {
        ReadCommand command = searchCommand("SELECT * FROM %s WHERE expr(" + index + ", '" + text + "')");
        assertThat(command).isInstanceOf(PartitionRangeReadCommand.class);
        return AbstractJsonIndex.expression(command);
    }

    private void createTableWithIndex()
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + ScanningJsonIndex.class.getName() + '\'');
    }

    /**
     * What a read that has to be reconciled is given: nothing is purged.
     */
    @Test
    public void testRowsThatAreNotPurged()
    {
        createTableWithIndex();
        TableMetadata table = currentTableMetadata();
        ColumnMetadata doc = table.getColumn(ByteBufferUtil.bytes("doc"));
        ColumnMetadata note = table.getColumn(ByteBufferUtil.bytes("note"));
        DecoratedKey key = table.partitioner.decorateKey(ByteBufferUtil.bytes("a"));
        for (String text : new String[]{ "{}", "{\"filter\": {}, \"sort\": {\"price\": 1}}", "{\"filter\": {\"price\": 1}, \"sort\": {\"price\": 1}}",
                                         "{\"filter\": {\"status\": {\"$ne\": \"new\"}}}", "{\"filter\": {\"$not\": {\"status\": \"new\"}}}",
                                         "{\"filter\": {\"_id\": \"a\"}}" })
        {
            JsonExpression expression = expression(text);
            Cell<?> tombstone = BufferCell.tombstone(doc, 1, NOW - 10);
            Cell<?> expired = BufferCell.expiring(doc, 1, 10, NOW - 10, ByteBufferUtil.bytes("{\"price\": 1}"));
            Cell<?> other = BufferCell.live(note, 1, ByteBufferUtil.bytes("x"));
            for (Cell<?> cell : new Cell<?>[]{ tombstone, expired, other })
            {
                Row row = BTreeRow.singleCellRow(Clustering.EMPTY, cell);
                assertThat(expression.isSatisfiedBy(table, key, row, NOW)).as(text + ' ' + cell).isFalse();
                assertThat(expression.place(RowKey.of(key), row, NOW)).as(text + ' ' + cell).isNull();
            }

            Cell<?> live = BufferCell.live(doc, 1, ByteBufferUtil.bytes("{\"price\": 1}"));
            Cell<?> expiring = BufferCell.expiring(doc, 1, 11, NOW - 10, ByteBufferUtil.bytes("{\"price\": 1}"));
            for (Cell<?> cell : new Cell<?>[]{ live, expiring })
                assertThat(expression.isSatisfiedBy(table, key, BTreeRow.singleCellRow(Clustering.EMPTY, cell), NOW)).as(text + ' ' + cell).isTrue();
        }
    }

    @Test
    public void testSortedRowsAgainstWholeDocuments() throws Exception
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + ScanningJsonIndex.class.getName() +
                            "' WITH OPTIONS = {'text_paths': 'title, description, maker.name', 'typing_paths': 'title', 'index_analyzer': 'english'}");
        AbstractJsonIndex jsonIndex = (AbstractJsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index);
        TableMetadata table = currentTableMetadata();
        ColumnMetadata doc = table.getColumn(ByteBufferUtil.bytes("doc"));
        RandomTextTable random = new RandomTextTable(new Random(0), 60);
        JsonTableModel model = new JsonTableModel();
        for (int i = 0; i < 200; i++)
            model.apply(random.write());
        model.apply(JsonTableModel.Write.insert("a", "{\"a.b\":[{\"price\":2},{\"price\":2}],\"maker\":{\"name\":\"running\"},\"title\":[\"red\",\"running shoes\"]}", null, 1));

        List<String> queries = new ArrayList<>();
        queries.add("{\"sort\":{\"a&.b.0.price\":1}}");
        queries.add("{\"filter\":{\"_id\":\"a\",\"a&.b\":{\"$size\":2}},\"sort\":{\"a&.b.0.price\":1}}");
        queries.add("{\"filter\":{\"a&.b.1.price\":2},\"sort\":{\"a&.b\":1}}");
        queries.add("{\"filter\":{\"maker.name\":{\"$match\":\"running\"}},\"sort\":{\"maker\":1}}");
        queries.add("{\"sort\":{\"$search\":{\"query\":\"runn\",\"prefix\":true,\"path\":[\"title\",\"maker.name\"]}}}");
        for (int i = 0; i < 100; i++)
        {
            RandomTextTable.Query query = random.query();
            if (query.sort != null || query.search != null)
                queries.add(query.expression());
        }

        List<JsonTableModel.Row> rows = model.rows();
        rows.removeIf(row -> row.doc == null);
        List<ObjectValue> documents = new ArrayList<>();
        List<TextDocument> texts = new ArrayList<>();
        for (JsonTableModel.Row row : rows)
        {
            ObjectValue document = DocumentParser.parse(ByteBufferUtil.bytes(row.doc), AbstractJsonIndex.LIMITS.maxNumberLength, DocumentParser.UNLIMITED_VALUES).root();
            documents.add(document);
            texts.add(jsonIndex.textPaths().document(document));
        }
        Texts.CountedWords words = new Texts.CountedWords(texts);
        int withWords = 0;
        for (String query : queries)
        {
            JsonExpression expression = jsonIndex.customExpressionFor(table, ByteBufferUtil.bytes(query));
            SortOrder sort = expression.query().sort();
            TextPaths paths = jsonIndex.textPaths().forQuery(expression.query());
            JsonMatcher matcher = new JsonMatcher(expression.conditions(), paths);
            TextScorer scorer = null;
            JsonExpression allRows = null;
            JsonExpression allRowsByWords = null;
            if (sort.search() != null)
            {
                TextStatistics statistics = TextStatistics.of(sort.search(), List.of(words), steps -> {});
                RankedText ranked = RankedText.of(sort.search(), statistics, false);
                expression = expression.withRankedText(ranked);
                scorer = new TextScorer(ranked);
                allRows = jsonIndex.customExpressionFor(table, SearchWriter.withoutRank(ByteBufferUtil.bytes(query), AbstractJsonIndex.LIMITS.maxNumberLength));
                allRowsByWords = allRows.withFoundWords(ranked.withFoundWords(sort.search(), statistics, true));
                withWords += allRowsByWords == allRows ? 0 : 1;
            }
            for (int i = 0; i < rows.size(); i++)
            {
                JsonTableModel.Row row = rows.get(i);
                ByteBuffer text = ByteBufferUtil.bytes(row.doc);
                RowKey key = RowKey.of(table.partitioner.decorateKey(ByteBufferUtil.bytes(row.id)));
                Row live = BTreeRow.singleCellRow(Clustering.EMPTY, BufferCell.live(doc, 1, text));
                MatchedDocument whole = new MatchedDocument(documents.get(i), paths);
                boolean matches = matcher.matchesParsed(key.partitionKey.getKey(), whole);
                assertThat(expression.isSatisfiedBy(table, key.partitionKey, live, NOW)).as("%s on %s", query, row).isEqualTo(matches);
                byte[] expected;
                if (sort.isByPath())
                    expected = JsonTableModel.sortKey(row, sort);
                else
                {
                    float score = scorer.score(whole.text());
                    expected = Float.isNaN(score) ? null : SortedPlace.scoreKey(score);
                }
                assertThat(expression.sortKey(key, new ColumnDocuments(doc).documentOf(key.partitionKey, live))).as("%s on %s", query, row).isEqualTo(expected);
                assertThat(expression.place(key, live, NOW)).as("%s on %s", query, row)
                                                          .isEqualTo(matches && expected != null ? new SortedPlace(expected, key) : null);
                if (allRows != null)
                    assertThat(allRowsByWords.isSatisfiedBy(table, key.partitionKey, live, NOW)).as("%s on %s", query, row)
                                                                                                  .isEqualTo(allRows.isSatisfiedBy(table, key.partitionKey, live, NOW));
            }
        }
        assertThat(withWords).isPositive();
    }

    @Test
    public void testInvalidValueOutsideSortPath()
    {
        createTableWithIndex();
        JsonExpression expression = expression("{\"sort\":{\"price\":1}}");
        Row row = BTreeRow.singleCellRow(Clustering.EMPTY, BufferCell.live(currentTableMetadata().getColumn(ByteBufferUtil.bytes("doc")), 1, ByteBufferUtil.bytes("{\"price\":1,\"other\":[{\"name\":\"bad\\q\"}]}")));
        assertThat(expression.sortKey(null, new ColumnDocuments(currentTableMetadata().getColumn(ByteBufferUtil.bytes("doc"))).documentOf(null, row))).isNull();
    }

    @Test
    public void testFilterKeys()
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + ScanningJsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, brand'}");
        String filter = "{\"filter\": {\"a\": 1, \"title\": {\"$match\": \"red\"}}";
        ByteBuffer key = expression(filter + '}').filterKey();
        for (String same : new String[]{ filter + ", \"sort\": {\"n\": 1}}", filter + ", \"sort\": {\"title\": \"red\"}}", "{\"sort\": {\"brand\": \"x\"}, " + filter.substring(1) + '}' })
            assertThat(expression(same).filterKey()).as(same).isEqualTo(key);
        Set<ByteBuffer> others = new HashSet<>();
        String[] filters = { "{\"a\": 1, \"title\": {\"$match\": \"blue\"}}", "{\"a\": 1, \"brand\": {\"$match\": \"red\"}}", "{\"a\": 1, \"title\": \"red\"}", "{\"a\": 2, \"title\": {\"$match\": \"red\"}}",
                             "{\"a\": {\"$gt\": 1}}", "{\"a\": {\"$gte\": 1}}", "{\"a\": \"" + "x".repeat(2000) + "\"}", "{\"a\": \"" + "x".repeat(2000) + "y\"}",
                             "{\"_id\": \"a\"}", "{\"_id\": \"b\"}", "{\"_id\": {\"$ne\": \"a\"}}" };
        for (String other : filters)
            others.add(expression("{\"filter\": " + other + '}').filterKey());
        others.add(key);
        assertThat(others).hasSize(filters.length + 1);
    }

    @Test
    public void testNameWithoutTheIndex()
    {
        createTableWithIndex();
        ReadCommand command = searchCommand("SELECT * FROM %s WHERE expr(" + index + ", '{\"sort\": {\"price\": 1}}')");
        assertThat(command.name()).contains("expr(" + index);
        dropIndex("DROP INDEX %s." + index);
        assertThat(command.name()).contains("expr(" + index);
        dropTable("DROP TABLE %s");
        assertThat(command.name()).contains("expr(" + index);
    }

    /**
     * A replica makes the expression while it reads a message, and must not fail there.
     */
    @Test
    public void testInvalidTextFailsWhenItIsUsed()
    {
        createTableWithIndex();
        AbstractJsonIndex jsonIndex = (AbstractJsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index);
        for (String text : new String[]{ "", "not JSON", "{\"filter\": {\"a\": {\"$foo\": 1}}}" })
        {
            JsonExpression expression = jsonIndex.customExpressionFor(currentTableMetadata(), ByteBufferUtil.bytes(text));
            assertThatThrownBy(expression::query).as(text).isInstanceOf(InvalidRequestException.class);
            assertThatThrownBy(expression::conditions).as(text).isInstanceOf(InvalidRequestException.class);
        }
    }
}
