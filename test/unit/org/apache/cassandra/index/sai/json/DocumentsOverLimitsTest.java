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
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.Set;

import org.junit.Test;

import com.datastax.driver.core.exceptions.ReadFailureException;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.index.json.JsonSAITester;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.JsonIndexSettings;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.JsonTableModel.Query;
import org.apache.cassandra.index.json.JsonTableModel.Row;
import org.apache.cassandra.index.json.JsonTableModel.Write;
import org.apache.cassandra.index.json.SortedEntries;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.search.PageLimit;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.sai.disk.json.SegmentReader;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Queries find documents that are over the limits of the index, because they were there before it.
 */
public class DocumentsOverLimitsTest extends JsonSAITester
{
    private final JsonTableModel model = new JsonTableModel();
    private String index;
    private long timestamp = 1000;

    private void createTableWithoutIndex()
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        disableCompaction();
    }

    private void createJsonIndex()
    {
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + '\'');
    }

    private void write(Write write)
    {
        execute(write.cql, write.values);
        model.apply(write);
    }

    /**
     * As a write does that was sent before the index was there.
     */
    private void writeUnchecked(String id, String doc)
    {
        new RowUpdateBuilder(currentTableMetadata(), ++timestamp, id).add("doc", doc).build().applyUnsafe();
        model.apply(Write.updateDoc(id, doc, timestamp));
    }

    private void assertSameAsModel(String message)
    {
        for (Query query : DocumentsOverLimits.queries())
        {
            for (int pageSize : new int[]{ 2, 100 })
            {
                List<Row> rows = new ArrayList<>();
                for (UntypedResultSet.Row row : searchRows(query.cql(index), pageSize))
                    rows.add(new Row(row.getString("id"), row.has("doc") ? row.getString("doc") : null, row.has("note") ? row.getString("note") : null));
                JsonTableModel.assertSameRows(message + ", " + (query.expression().length() > 1000 ? "long name" : query), model.select(query), rows);
            }
        }
    }

    @Test
    public void testDocumentsFromBeforeTheIndex()
    {
        createTableWithoutIndex();
        write(Write.updateDoc("other", "{\"kind\": \"y\", \"n\": 0, \"z\": 1}", ++timestamp));
        DocumentsOverLimits.whole().forEach((id, doc) -> write(Write.updateDoc(id, doc, ++timestamp)));
        flush();
        DocumentsOverLimits.notWhole().forEach((id, doc) -> write(Write.updateDoc(id, doc, ++timestamp)));
        createJsonIndex();
        assertSameAsModel("on disk");

        write(Write.updateDoc("one more", "{\"kind\": \"y\", \"n\": 6, \"z\": 94}", ++timestamp));
        flush();
        compact();
        assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(1);
        assertSameAsModel("after a merge");

        write(Write.updateDoc("paths", "{\"kind\": \"x\", \"n\": 7}", ++timestamp));
        write(Write.deleteRow("path", ++timestamp));
        assertSameAsModel("replaced in the memtable");
        flush();
        assertSameAsModel("replaced on disk");
    }

    @Test
    public void testDocumentsInTheMemtable()
    {
        createTableWithoutIndex();
        index = createIndexWith("'max_members': '2000', 'max_array_elements': '1000', 'max_values': '10000'");
        write(Write.updateDoc("other", "{\"kind\": \"y\", \"n\": 0, \"z\": 1}", ++timestamp));
        for (Map<String, String> documents : List.of(DocumentsOverLimits.whole(), DocumentsOverLimits.notWhole()))
        {
            documents.forEach((id, doc) -> {
                assertThatThrownBy(() -> execute("INSERT INTO %s (id, doc) VALUES (?, ?)", id, doc)).isInstanceOf(InvalidRequestException.class);
                writeUnchecked(id, doc);
            });
        }
        assertSameAsModel("in memory");
        flush();
        assertSameAsModel("flushed");
        // the memtable has the newer document
        writeUnchecked("paths", DocumentsOverLimits.notWhole().get("path"));
        assertSameAsModel("replaced by another one");
    }

    private void assertRefused(String doc, String message)
    {
        assertThatThrownBy(() -> execute("INSERT INTO %s (id, doc) VALUES ('refused', ?)", doc)).isInstanceOf(InvalidRequestException.class).hasMessageContaining(message);
    }

    private String createIndexWith(String options)
    {
        return createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {" + options + '}');
    }

    /**
     * An option of the index comes before the limits of its keyspace, and these before those of the node.
     */
    @Test
    public void testLimitsOfIndexAndKeyspace()
    {
        String members = "{\"a\": 1, \"b\": 2, \"c\": 3, \"d\": 4}";
        String elements = "{\"a\": [1, 2, 3, 4, 5]}";
        createTableWithoutIndex();
        index = createIndexWith("'max_members': '3', 'max_array_elements': '4', 'max_values': '5'");
        assertRefused(members, "more than 3 object members");
        assertRefused(elements, "Array of 5 elements, more than 4");
        assertRefused("{\"a\": [1, 2], \"b\": [3, 4]}", "more than 5 values");
        execute("INSERT INTO %s (id, doc) VALUES ('k', '{\"a\": [1, 2, 3, 4]}')");

        try
        {
            AbstractJsonIndex.settings = new JsonIndexSettings()
            {
                @Override
                public DocumentLimits documentLimits(String keyspace)
                {
                    return keyspace.equals(KEYSPACE) ? DocumentLimits.ofWrites(3, 4, 100) : JsonIndexSettings.super.documentLimits(keyspace);
                }
            };
            createTableWithoutIndex();
            createJsonIndex();
            assertRefused(members, "more than 3 object members");
            assertRefused(elements, "Array of 5 elements, more than 4");

            createTableWithoutIndex();
            index = createIndexWith("'max_members': '5'");
            execute("INSERT INTO %s (id, doc) VALUES ('k', ?)", members);
            assertRefused(elements, "Array of 5 elements, more than 4");
        }
        finally
        {
            AbstractJsonIndex.settings = JsonIndexSettings.OF_NODE;
        }
        execute("INSERT INTO %s (id, doc) VALUES ('k', ?)", elements);
    }

    /**
     * Another coordinator has accepted the document, or the limits were higher.
     */
    @Test
    public void testStoredDocumentsOverLowerLimits()
    {
        createTableWithoutIndex();
        index = createIndexWith("'max_members': '100000', 'max_array_elements': '200000', 'max_values': '300000'");
        write(Write.updateDoc("other", "{\"kind\": \"y\", \"n\": 0, \"z\": 1}", ++timestamp));
        DocumentsOverLimits.whole().forEach((id, doc) -> {
            if (!id.equals("deep"))
                write(Write.updateDoc(id, doc, ++timestamp));
        });
        flush();
        dropIndex("DROP INDEX %s." + index);
        index = createIndexWith("'max_members': '3', 'max_array_elements': '3', 'max_values': '3'");
        assertSameAsModel("built with lower limits");
        writeUnchecked("array", DocumentsOverLimits.whole().get("members"));
        assertSameAsModel("in memory");
        flush();
        compact();
        assertSameAsModel("after a merge");
    }

    @Test
    public void testInvalidLimits()
    {
        createTableWithoutIndex();
        for (String limit : List.of("0", "-1", "1000001", "9999999999", "x", ""))
        {
            for (String option : List.of("max_members", "max_array_elements", "max_values"))
                assertThatThrownBy(() -> createIndexWith('\'' + option + "': '" + limit + '\'')).hasStackTraceContaining("The option " + option + " must be a whole number between 1 and 1000000: " + limit);
        }
    }

    /**
     * The entries are those of the moment before the write, which has the document that the row has when it is read.
     */
    @Test
    public void testReplacedWhileAPageIsRead() throws Exception
    {
        for (boolean isFlushed : new boolean[]{ false, true })
        {
            createTableWithoutIndex();
            createJsonIndex();
            for (int i = 0; i < 5; i++)
                writeUnchecked("k" + i, overLimit("\"price\": " + i));
            if (isFlushed)
                flush();
            for (boolean isWhole : new boolean[]{ false, true })
            {
                try (SortedEntries entries = sortedEntries("{\"sort\": {\"price\": 1}}"))
                {
                    writeUnchecked("k3", isWhole ? "{\"price\": 3, \"n\": 1}" : overLimit("\"price\": 3, \"n\": 1"));
                    List<String> ids = new ArrayList<>();
                    for (SortedEntries.Entry entry = entries.next(); entry != null; entry = entries.next())
                        ids.add(UTF8Type.instance.compose(entry.place.key.partitionKey.getKey()));
                    assertThat(ids).as(isFlushed + " " + isWhole).containsExactly("k0", "k1", "k2", "k3", "k4");
                }
            }
        }
    }

    /**
     * The same for the entries by score.
     */
    @Test
    public void testReplacedWhileARankedPageIsRead() throws Exception
    {
        for (boolean isFlushed : new boolean[]{ false, true })
        {
            createTableWithoutIndex();
            index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
            for (int i = 0; i < 5; i++)
                writeUnchecked("k" + i, overLimit("\"title\": \"red\""));
            if (isFlushed)
                flush();
            JsonIndex ofTable = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index);
            JsonExpression expression = ofTable.customExpressionFor(currentTableMetadata(), ByteBufferUtil.bytes("{\"sort\": {\"$search\": {\"query\": \"red\", \"path\": \"title\"}}}"));
            TextQuery query = expression.query().sort().search();
            expression = expression.withRankedText(RankedText.of(query, ofTable.statistics(query, null, null, new PageLimit(Long.MAX_VALUE, 0)), false));
            for (boolean isWhole : new boolean[]{ false, true })
            {
                try (SortedEntries entries = ofTable.sortedEntries(expression, List.of(DataRange.allData(getCurrentColumnFamilyStore().getPartitioner()).keyRange()), null, 100, FBUtilities.nowInSeconds(), new PageLimit(Long.MAX_VALUE, 0)))
                {
                    writeUnchecked("k3", isWhole ? "{\"title\": \"red\", \"n\": 1}" : overLimit("\"title\": \"red\", \"n\": 1"));
                    List<String> ids = new ArrayList<>();
                    for (SortedEntries.Entry entry = entries.next(); entry != null; entry = entries.next())
                        ids.add(UTF8Type.instance.compose(entry.place.key.partitionKey.getKey()));
                    assertThat(ids).as(isFlushed + " " + isWhole).containsExactlyInAnyOrder("k0", "k1", "k2", "k3", "k4");
                }
            }
        }
    }

    /**
     * The words of documents that aren't indexed whole are cut for each ranked search.
     */
    @Test
    public void testStepsOfARankedSearch() throws Exception
    {
        createTableWithoutIndex();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
        for (int i = 0; i < 3; i++)
            writeUnchecked("k" + i, overLimit("\"title\": \"" + "red ".repeat(1000) + '"'));
        JsonIndex ofTable = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index);
        JsonExpression expression = ofTable.customExpressionFor(currentTableMetadata(), ByteBufferUtil.bytes("{\"sort\": {\"$search\": {\"query\": \"red\", \"path\": \"title\"}}}"));
        TextQuery query = expression.query().sort().search();
        expression = expression.withRankedText(RankedText.of(query, ofTable.statistics(query, null, null, new PageLimit(Long.MAX_VALUE, 0)), false));
        AtomicLong steps = new AtomicLong();
        try (SortedEntries entries = ofTable.sortedEntries(expression, List.of(DataRange.allData(getCurrentColumnFamilyStore().getPartitioner()).keyRange()), null, 100, FBUtilities.nowInSeconds(), steps::addAndGet))
        {
            assertThat(entries.next()).isNotNull();
        }
        // the number of words is rounded down
        assertThat(steps.get()).isGreaterThan(3 * (SearchSteps.ROW_READ + 900 * SearchSteps.WORD_READ));
    }

    @Test
    public void testPhraseInDocumentsOverTheLimit() throws Throwable
    {
        createTableWithoutIndex();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, all', 'sources.all': 'title, attr.*'}");
        writeUnchecked("member", overLimit("\"attr\": {\"color\": \"red shoes\"}"));
        writeUnchecked("ordered", overLimit("\"title\": \"red shoes\""));
        writeUnchecked("reversed", overLimit("\"title\": \"shoes red\""));
        String select = "SELECT id FROM %s WHERE expr(" + index + ", ?)";
        String phrase = "{\"title\": {\"$phrase\": \"red shoes\"}}";
        beforeAndAfterFlush(() -> {
            assertRows(executeSearch(select, "{\"filter\": " + phrase + '}'), row("ordered"));
            assertRowsIgnoringOrder(executeSearch(select, "{\"filter\": {\"$not\": " + phrase + "}}"), row("reversed"), row("member"));
            // a path with the texts of others
            assertRowsIgnoringOrder(executeSearch(select, "{\"filter\": {\"all\": {\"$phrase\": \"red shoes\"}}}"), row("ordered"), row("member"));
            assertRowsIgnoringOrder(executeSearch(select, "{\"filter\": {\"all\": {\"$match\": \"red\"}}}"), row("ordered"), row("member"), row("reversed"));
            assertRowsIgnoringOrder(executeSearch(select + " LIMIT 10", "{\"sort\": {\"all\": \"red\"}}"), row("ordered"), row("member"), row("reversed"));
        });
    }

    /**
     * Documents that aren't parsed, with too many bytes and with too many values, are found by their own words and not by those of the document before.
     */
    @Test
    public void testWordsOfDocumentsThatAreNotParsed()
    {
        createTableWithoutIndex();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, all', 'sources.all': 'other, title'}");
        for (int i = 0; i < 20; i++)
            writeUnchecked("red" + i, "{\"title\": \"red\"}");
        writeUnchecked("green", "{\"title\": \"green\", \"long\": \"" + "a".repeat(4_200_000) + "\"}");
        writeUnchecked("red20", "{\"title\": \"red\"}");
        writeUnchecked("blue", "{\"title\": \"blue\", \"many\": [1" + ",1".repeat(DocumentLimits.MOST_VALUES) + "]}");
        // a search reads such documents for their place and as hits, which is more than the tests let a read have
        boolean areEnabled = DatabaseDescriptor.getReadThresholdsEnabled();
        DatabaseDescriptor.setReadThresholdsEnabled(false);
        try
        {
            assertFoundByOwnWords("in memory");
            flush();
            assertFoundByOwnWords("on disk");
            writeUnchecked("red20", "{\"title\": \"red\"}");
            flush();
            compact();
            assertFoundByOwnWords("compacted");
            getCurrentColumnFamilyStore().indexManager.rebuildIndexesBlocking(Set.of(index));
            assertFoundByOwnWords("built again");
        }
        finally
        {
            DatabaseDescriptor.setReadThresholdsEnabled(areEnabled);
        }
    }

    private void assertFoundByOwnWords(String message)
    {
        for (String word : new String[]{ "red", "green", "blue" })
        {
            for (String expression : new String[]{ "{\"sort\": {\"title\": \"" + word + "\"}}", "{\"filter\": {\"title\": {\"$match\": \"" + word + "\"}}}",
                                                    "{\"sort\": {\"all\": \"" + word + "\"}}", "{\"filter\": {\"all\": {\"$phrase\": \"" + word + "\"}}}" })
            {
                List<String> ids = new ArrayList<>();
                for (UntypedResultSet.Row row : executeSearch("SELECT id FROM %s WHERE expr(" + index + ", '" + expression + "') LIMIT 100"))
                    ids.add(row.getString("id"));
                assertThat(ids).as(message + ", " + expression).hasSize(word.equals("red") ? 21 : 1).allMatch(id -> id.startsWith(word));
            }
        }
    }

    /**
     * Each batch of a page asks for the entries again.
     */
    @Test
    public void testPlacesAreReadOnce() throws Throwable
    {
        Injections.Counter reads = Injections.newCounter("reads_of_entries")
                                             .add(InvokePointBuilder.newInvokePoint().onClass(BatchedEntries.class).onMethod("read"))
                                             .build();
        Injections.inject(reads);
        for (boolean isFlushed : new boolean[]{ false, true })
        {
            createTableWithoutIndex();
            createJsonIndex();
            for (int i = 0; i < 50; i++)
                writeUnchecked("k" + i, overLimit("\"price\": " + i));
            if (isFlushed)
                flush();
            for (int i = 0; i < 3; i++)
            {
                reads.reset();
                try (SortedEntries entries = sortedEntries("{\"sort\": {\"price\": -1}}"))
                {
                    assertThat(entries.next().place.key.partitionKey.getKey()).isEqualTo(ByteBufferUtil.bytes("k49"));
                }
                assertThat(reads.get()).isEqualTo(i == 0 ? 50 : 0);
            }
            AtomicBoolean isStopped = new AtomicBoolean();
            SearchLimit work = steps -> {
                if (isStopped.get())
                    throw new AbortedOperationException();
            };
            try (SortedEntries entries = sortedEntries("{\"sort\": {\"n\": -1}}", work))
            {
                isStopped.set(true);
                assertThatThrownBy(entries::next).isInstanceOf(AbortedOperationException.class);
            }
        }
    }

    /**
     * The index has only the starts of long strings, so all rows with the same one are read for their order. The filter has to say before which rows can match.
     */
    @Test
    public void testRowsWithTheSameStartOfAString() throws Throwable
    {
        Injections.Counter reads = Injections.newCounter("reads_of_strings")
                                             .add(InvokePointBuilder.newInvokePoint().onClass(BatchedEntries.class).onMethod("read"))
                                             .build();
        Injections.inject(reads);
        createTableWithoutIndex();
        createJsonIndex();
        for (int i = 0; i < 300; i++)
            writeUnchecked("k" + i, "{\"price\": \"" + "p".repeat(200) + (1000 + i) + "\", \"kind\": " + i + '}');
        ConditionChoice.readsWithoutIndex = Long.MAX_VALUE;
        try
        {
            for (int i = 0; i < 2; i++)
            {
                reads.reset();
                try (SortedEntries entries = sortedEntries("{\"filter\": {\"kind\": {\"$in\": [3, 250]}}, \"sort\": {\"price\": -1}}"))
                {
                    assertThat(entries.next().place.key.partitionKey.getKey()).isEqualTo(ByteBufferUtil.bytes("k250"));
                    assertThat(entries.next().place.key.partitionKey.getKey()).isEqualTo(ByteBufferUtil.bytes("k3"));
                    assertThat(entries.next()).isNull();
                }
                assertThat(reads.get()).isEqualTo(2);
                flush();
            }
        }
        finally
        {
            ConditionChoice.readsWithoutIndex = -1;
        }
    }

    private static String overLimit(String members)
    {
        return '{' + members + ", \"" + "p".repeat(1100) + "\": 1}";
    }

    private SortedEntries sortedEntries(String expression)
    {
        return sortedEntries(expression, new PageLimit(Long.MAX_VALUE, 0));
    }

    private SortedEntries sortedEntries(String expression, SearchLimit work)
    {
        JsonIndex ofTable = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index);
        return ofTable.sortedEntries(ofTable.customExpressionFor(currentTableMetadata(), ByteBufferUtil.bytes(expression)),
                                     List.of(DataRange.allData(getCurrentColumnFamilyStore().getPartitioner()).keyRange()), null, 100, FBUtilities.nowInSeconds(), work);
    }

    @Test
    public void testTooManyDocumentsNotIndexedWhole()
    {
        createTableWithoutIndex();
        String doc = DocumentsOverLimits.notWhole().get("deepest");
        for (int i = 0; i <= SegmentReader.MAX_NOT_WHOLE; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, doc);
        createJsonIndex();
        String query = "SELECT id FROM %s WHERE expr(" + index + ", '{\"filter\": {\"kind\": \"y\"}}')";
        assertThatThrownBy(() -> executeNet(query)).isInstanceOf(ReadFailureException.class);
        assertThatThrownBy(() -> executeNet(query.replace("SELECT id", "SELECT count(*)"))).isInstanceOf(ReadFailureException.class);

        execute("DELETE FROM %s WHERE id = 'k0'");
        flush();
        compact();
        assertThat(executeNet(query).all()).isEmpty();
    }
}
