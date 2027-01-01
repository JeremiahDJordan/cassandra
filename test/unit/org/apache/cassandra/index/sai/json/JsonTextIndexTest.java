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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.IntPredicate;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.codahale.metrics.Histogram;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import com.datastax.driver.core.exceptions.ProtocolError;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.WriteContext;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.FilteredKeys;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.JsonTableModel.Row;
import org.apache.cassandra.index.json.JsonTableModel.Write;
import org.apache.cassandra.index.json.JsonTextIndexTester;
import org.apache.cassandra.index.json.RandomTextTable;
import org.apache.cassandra.index.json.RandomTextTable.Query;
import org.apache.cassandra.index.json.SearchExamples;
import org.apache.cassandra.index.json.SortedEntries;
import org.apache.cassandra.index.json.TextModel;
import org.apache.cassandra.index.json.search.JsonSearchMetrics;
import org.apache.cassandra.index.json.search.NarrowSearches;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.transactions.IndexTransaction;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.service.reads.sorted.SortedPlace;
import org.apache.cassandra.transport.ProtocolException;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

public class JsonTextIndexTest extends JsonTextIndexTester
{
    @Override
    protected String indexClass()
    {
        return JsonIndex.class.getName();
    }

    /**
     * The other words of the document are found.
     */
    @Test
    public void testWarningForALongWord()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        String name = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title', 'index_analyzer': 'keyword'}");
        String warning = String.format(IndexContext.TERM_NOT_INDEXED_WARNING, "doc", KEYSPACE, name);
        for (int length : new int[]{ 1024, 1025 })
        {
            ClientWarn.instance.captureWarnings();
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + length, "{\"title\": [\"short\", \"" + "x".repeat(length) + "\"]}");
            List<String> warnings = ClientWarn.instance.getWarnings();
            ClientWarn.instance.resetWarnings();
            if (length > 1024)
                assertThat(warnings).containsExactly(warning);
            else
                assertThat(warnings).isNull();
        }
        assertThat(executeSearch("SELECT id FROM %s WHERE expr(" + name + ", '{\"sort\": {\"title\": \"short\"}}') LIMIT 5")).hasSize(2);
    }

    /**
     * A build reads the documents of the sstable, for which no client waits.
     */
    @Test
    public void testLogOfALongWordInABuild()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        execute("INSERT INTO %s (id, doc) VALUES ('a', ?)", "{\"title\": [\"short\", \"" + "x".repeat(1025) + "\"]}");
        flush();
        Logger logger = (Logger) LoggerFactory.getLogger(SSTableSegmentWriter.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        String name;
        try
        {
            name = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title', 'index_analyzer': 'keyword'}");
        }
        finally
        {
            logger.detachAppender(appender);
        }
        String descriptor = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next().descriptor.toString();
        assertThat(appender.list.stream().map(ILoggingEvent::getFormattedMessage).filter(message -> message.contains(name) && message.contains(descriptor) && message.contains("max term size"))).hasSize(1);
        assertThat(executeSearch("SELECT id FROM %s WHERE expr(" + name + ", '{\"sort\": {\"title\": \"short\"}}') LIMIT 5")).hasSize(1);
    }

    /**
     * A segment that was made without words, or with those of other paths, isn't used for words, and one with words does no harm to an index without them.
     */
    @Test
    public void testFilesOfAnIndexWithOtherPaths() throws Exception
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        for (int i = 0; i < 100; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"title\": \"some word" + i % 10 + "\", \"body\": \"any word" + i % 5 + "\"}");
        flush();
        String[][] textPaths = { { "", "" }, { "title", "" }, { "title", "title" }, { "body", "body" }, { "title, body", "title" }, { "title", "" }, { "", "" } };
        Map<File, byte[]> left = new LinkedHashMap<>();
        for (String[] paths : textPaths)
        {
            // as if a drop hadn't deleted them
            for (Map.Entry<File, byte[]> file : left.entrySet())
                Files.write(file.getKey().toPath(), file.getValue());
            createIndex("CREATE CUSTOM INDEX words ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = {" +
                        (paths[0].isEmpty() ? "" : "'text_paths': '" + paths[0] + '\'') + (paths[1].isEmpty() ? "" : ", 'typing_paths': '" + paths[1] + '\'') + '}');
            assertWords(paths[0]);
            execute("INSERT INTO %s (id, doc) VALUES ('other', '{\"title\": \"other\"}')");
            flush();
            compact();
            assertWords(paths[0]);

            left = filesOfIndex();
            dropIndex("DROP INDEX %s.words");
        }
    }

    /**
     * The words of another analyzer aren't used either.
     */
    @Test
    public void testFilesOfAnIndexWithAnotherAnalyzer() throws Exception
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        for (int i = 0; i < 100; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"title\": \"some word" + i % 10 + "\"}");
        flush();
        Map<File, byte[]> left = new LinkedHashMap<>();
        // one makes a word of the whole text
        for (String analyzer : List.of("standard", "lowercase", "standard"))
        {
            for (Map.Entry<File, byte[]> file : left.entrySet())
                Files.write(file.getKey().toPath(), file.getValue());
            createIndex("CREATE CUSTOM INDEX words ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title', 'index_analyzer': '" + analyzer + "'}");
            assertRowCount("{\"filter\": {\"title\": {\"$match\": \"word3\"}}}", analyzer.equals("standard") ? 10 : 0);
            assertRowCount("{\"filter\": {\"title\": {\"$match\": {\"query\": \"some word3\", \"matchCriteria\": \"all\"}}}}", 10);
            left = filesOfIndex();
            dropIndex("DROP INDEX %s.words");
        }
    }

    protected Map<File, byte[]> filesOfIndex() throws IOException
    {
        LifecycleTransaction.waitForDeletions();
        Map<File, byte[]> files = new LinkedHashMap<>();
        for (File file : getCurrentColumnFamilyStore().getDirectories().getCFDirectories().get(0).tryList(file -> file.name().contains("SAI+")))
            files.put(file, Files.readAllBytes(file.toPath()));
        assertThat(files).isNotEmpty();
        return files;
    }

    /**
     * A search with an unfinished word reads the rows of a filter only if they are few, wherever they are.
     */
    @Test
    public void testExpectedRowsOfAFilter() throws Exception
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        String name = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title'}");
        for (int i = 0; i < 1000; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"title\": \"word\", \"few\": " + (i % 100 == 0) + ", \"half\": " + i % 2 + '}');
        for (int i = 0; i < 2; i++)
        {
            assertThat(expected(name, "{\"few\": true}")).isEqualTo(10);
            assertThat(expected(name, "{\"half\": 1}")).isEqualTo(500);
            assertThat(expected(name, "{\"half\": 1, \"few\": true}")).isBetween(0L, 10L);
            assertThat(expected(name, "{\"half\": 2}")).isZero();
            flush();
        }
        // half of them on the disk and half in memory
        for (int i = 1000; i < 2000; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"half\": " + i % 2 + '}');
        assertThat(expected(name, "{\"half\": 1}")).isEqualTo(1000);
    }

    /**
     * A list of many values isn't looked up for the few rows of a tenant in each segment, and these rows together are still few.
     */
    @Test
    public void testExpectedRowsOfASmallTenantWithManyGroups() throws Exception
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        String name = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title'}");
        for (int i = 0; i < 900; i++)
        {
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "small" + i, "{\"title\": \"word\", \"tenant\": \"small\", \"group\": " + i + '}');
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "big" + i, "{\"title\": \"word\", \"tenant\": \"big\", \"group\": " + i + '}');
            if (i % 45 == 44)
                flush();
        }
        assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(20);
        String groups = IntStream.range(890, 1890).mapToObj(String::valueOf).collect(Collectors.joining(", "));
        long[] spent = new long[1];
        assertThat(expected(name, "{\"tenant\": \"small\", \"group\": {\"$in\": [" + groups + "]}}", steps -> spent[0] += steps)).isBetween(10L, 900L);
        // the groups aren't looked up in the sstables, as each has few rows of the tenant
        assertThat(spent[0]).isLessThan(100L * SearchSteps.LOOKUP);
    }

    /**
     * Each condition has many rows. Reading the two keys left by both costs less than reading either list.
     */
    @Test
    public void testKeysOfAnExactCount() throws Exception
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        String name = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "'");
        for (int i = 0; i < 20_002; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"a\": " + (i < 10_002) + ", \"b\": " + (i >= 10_000) + '}');
        flush();

        long[] spent = new long[1];
        try (FilteredKeys keys = filteredKeys(name, "{\"a\": true, \"b\": true}", steps -> spent[0] += steps))
        {
            assertThat(keys.expected()).isEqualTo(2);
            spent[0] = 0;
            // The view ends before this write.
            execute("INSERT INTO %s (id, doc) VALUES ('k10000', '{}')");
            List<String> ids = new ArrayList<>();
            for (RowKey key = keys.next(); key != null; key = keys.next())
                ids.add(ByteBufferUtil.string(key.partitionKey.getKey()));
            assertThat(ids).containsExactlyInAnyOrder("k10000", "k10001");
            assertThat(spent[0]).isLessThan(10_000L * SearchSteps.ENTRY_OF_SEVERAL);
        }
    }

    /**
     * The rows that a node collects in a memtable count, before it chooses how to search.
     */
    @Test
    public void testStepsOfExpectedRowsInAMemtable() throws Exception
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        String name = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "'");
        for (int i = 0; i < 3000; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"n\": " + i % 3 + '}');
        long[] spent = new long[1];
        assertThat(expected(name, "{\"n\": {\"$in\": [0, 1]}}", steps -> spent[0] += steps)).isEqualTo(2000);
        assertThat(spent[0]).isGreaterThanOrEqualTo(2000L * SearchSteps.ENTRY + 2 * SearchSteps.LOOKUP_IN_MEMORY);
    }

    /**
     * To look up the values of a filter counts in each sstable, also if no row has one of them.
     */
    @Test
    public void testStepsOfManyValues() throws Exception
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        String name = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "'");
        for (int i = 0; i < 3; i++)
        {
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"n\": -1}");
            flush();
        }
        String values = IntStream.range(0, 1000).mapToObj(String::valueOf).collect(Collectors.joining(", "));
        long[] spent = new long[1];
        try (FilteredKeys keys = filteredKeys(name, "{\"n\": {\"$in\": [" + values + "]}}", steps -> spent[0] += steps))
        {
            assertThat(keys.next()).isNull();
        }
        assertThat(spent[0]).isGreaterThanOrEqualTo(3000L * SearchSteps.LOOKUP_IN_ORDER);
        assertThat(SearchSteps.lookedUp(Integer.MAX_VALUE)).isPositive();
    }

    /**
     * To test given keys counts as much as to look for each of them in the sstables.
     */
    @Test
    public void testStepsOfRetainedKeys() throws Exception
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        String name = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "'");
        List<RowKey> all = new ArrayList<>();
        for (int i = 0; i < 100; i++)
        {
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"n\": " + i % 2 + '}');
            all.add(RowKey.of(getCurrentColumnFamilyStore().decorateKey(ByteBufferUtil.bytes("k" + i))));
        }
        flush();
        Collections.sort(all);
        long[] spent = new long[1];
        try (FilteredKeys keys = filteredKeys(name, "{\"n\": 1}", steps -> spent[0] += steps))
        {
            assertThat(keys.retain(all)).hasSize(50);
        }
        assertThat(spent[0]).isGreaterThanOrEqualTo(100L * SearchSteps.LOOKUP);
    }

    private FilteredKeys filteredKeys(String name, String filter, SearchLimit work)
    {
        AbstractJsonIndex ofTable = (AbstractJsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(name);
        return ofTable.filteredKeys(ofTable.customExpressionFor(currentTableMetadata(), ByteBufferUtil.bytes("{\"filter\": " + filter + '}')),
                                    List.of(DataRange.allData(getCurrentColumnFamilyStore().getPartitioner()).keyRange()), FBUtilities.nowInSeconds(), work);
    }

    private long expected(String name, String filter) throws IOException
    {
        return expected(name, filter, steps -> {});
    }

    private long expected(String name, String filter, SearchLimit work) throws IOException
    {
        try (FilteredKeys keys = filteredKeys(name, filter, work))
        {
            return keys.expected();
        }
    }

    private void assertWords(String paths)
    {
        assertRowCount("{\"filter\": {\"title\": \"some word3\"}}", 10);
        if (paths.contains("title"))
            assertRowCount("{\"filter\": {\"title\": {\"$match\": \"word3\"}}}", 10);
        if (paths.contains("body"))
            assertRowCount("{\"filter\": {\"body\": {\"$match\": \"word3\"}}}", 20);
        for (String path : paths.isEmpty() ? new String[0] : paths.split(", "))
            assertRowCount("{\"filter\": {\"" + path + "\": {\"$match\": {\"query\": \"wor\", \"prefix\": true}}}}", 100);
    }

    private void assertRowCount(String expression, int expected)
    {
        UntypedResultSet rows = executeSearch("SELECT id FROM %s WHERE expr(words, '" + expression + "')");
        assertThat(rows.size()).as(expression).isEqualTo(expected);
    }

    private void createRows(Map<String, String> rows)
    {
        rows.forEach((id, doc) -> execute("INSERT INTO %s (id, doc) VALUES (?, ?)", id, doc));
    }

    private static final int[] PAGE_SIZES = { 1, 3, 7, 20, 50 };

    private void createChunks()
    {
        createTableWithIndex(SearchExamples.CHUNKS_OPTIONS);
        createRows(SearchExamples.CHUNKS);
    }

    private void createProducts()
    {
        createTableWithIndex(SearchExamples.PRODUCTS_OPTIONS);
        createRows(SearchExamples.PRODUCTS);
    }

    /**
     * @return the scores of the rows of a ranked search as a replica computes them, with weights from this node
     */
    private List<Double> scores(String expression, List<String> ids) throws Exception
    {
        AbstractJsonIndex json = (AbstractJsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index);
        JsonExpression search = json.customExpressionFor(currentTableMetadata(), ByteBufferUtil.bytes(expression));
        TextQuery query = search.query().sort().search();
        search = search.withRankedText(RankedText.of(query, json.statistics(query, null, null, steps -> {}), true));
        Map<String, Double> scores = new LinkedHashMap<>();
        PartitionRangeReadCommand all = PartitionRangeReadCommand.allDataRead(currentTableMetadata(), FBUtilities.nowInSeconds());
        try (ReadExecutionController controller = all.executionController();
             PartitionIterator partitions = all.executeInternal(controller))
        {
            while (partitions.hasNext())
            {
                try (RowIterator partition = partitions.next())
                {
                    SortedPlace place = search.place(RowKey.of(partition.partitionKey()), partition.next(), all.nowInSec());
                    if (place != null)
                        scores.put(ByteBufferUtil.string(partition.partitionKey().getKey()), (double) SortedPlace.score(place.sortKey));
                }
            }
        }
        List<Double> ofIds = new ArrayList<>();
        ids.forEach(id -> ofIds.add(scores.get(id)));
        return ofIds;
    }

    private void assertExamples(List<SearchExamples.Example> examples) throws Exception
    {
        for (int i = 0; i < 3; i++)
        {
            for (SearchExamples.Example example : examples)
            {
                assertThat(ids(example.expression, 50)).as(example.name).isEqualTo(example.ids);
                List<Double> scores = example.scores.isEmpty() ? example.scores : scores(example.expression, example.ids);
                for (int row = 0; row < example.scores.size(); row++)
                    assertThat(scores.get(row)).as(example.name + ' ' + example.ids.get(row)).isCloseTo(example.scores.get(row), within(0.00006));
            }
            if (i == 0)
                flush();
            else
                compact();
        }
    }

    @Test
    public void testExamples() throws Exception
    {
        for (SearchExamples.Table table : SearchExamples.TABLES)
        {
            createTableWithIndex(table.options);
            createRows(table.rows);
            assertExamples(table.examples);
        }
    }

    @Test
    public void testReplacedAndNewDocuments()
    {
        createChunks();
        String search = SearchExamples.OF_CHUNKS.get(0).expression;
        for (String id : new String[]{ "C1", "C2" })
            execute("DELETE FROM %s WHERE id = ?", id);
        assertThat(ids(search, 10)).isEmpty();
        execute("INSERT INTO %s (id, doc) VALUES ('C6', '{\"tenant\": \"acme\", \"text\": \"The leave of a parent\"}')");
        assertThat(ids(search, 10)).containsExactly("C6");

        createProducts();
        String red = SearchExamples.OF_PRODUCTS.get(0).expression;
        execute("INSERT INTO %s (id, doc) VALUES ('P1', ?)", SearchExamples.PRODUCTS.get("P1").replace("\"stock\": 12", "\"stock\": 0"));
        assertThat(ids(red, 10)).containsExactly("P3");
    }

    @Test
    public void testShortFormAndSearchesWithoutWords()
    {
        createProducts();
        assertThat(ids("{\"sort\": {\"title\": \"polish\"}}", 10)).containsExactly("P3");
        assertThat(ids("{\"filter\": {\"title\": {\"$match\": \"SHOE, polish\"}}}", 0)).containsExactly("P3");
        for (String text : new String[]{ "", " ,- ", "the" })
        {
            assertThat(ids("{\"sort\": {\"title\": \"" + text + "\"}}", 10)).isEmpty();
            assertThat(ids("{\"filter\": {\"title\": {\"$match\": \"" + text + "\"}}}", 0)).isEmpty();
        }
    }

    @Test
    public void testNegatedMatch() throws Throwable
    {
        createTableWithIndex("{'text_paths': 'title', 'index_analyzer': 'english'}");
        String red = "{\"price\": 1, \"title\": \"red\"}";
        String blue = "{\"price\": 2, \"title\": \"blue\"}";
        String empty = "{\"price\": 9, \"title\": \"\"}";
        createRows(Map.of("a", red,
                          "b", blue,
                          "missing", "{\"price\": 3}",
                          "null", "{\"price\": 4, \"title\": null}",
                          "number", "{\"price\": 5, \"title\": 7}",
                          "both", "{\"price\": 6, \"title\": [\"blue\", \"red\"]}",
                          "other", "{\"price\": 7, \"title\": [\"blue\", \"hat\"]}",
                          "numbers", "{\"price\": 8, \"title\": [1, 2]}",
                          "empty", empty));
        assertNegatedMatches("a", "b", "empty");
        flush();

        createRows(Map.of("a", blue, "b", red, "new", empty));
        execute("DELETE FROM %s WHERE id = 'empty'");
        runThenFlushThenCompact(() -> assertNegatedMatches("b", "a", "new"));
    }

    private void assertNegatedMatches(String redId, String blueId, String emptyId)
    {
        String red = "{\"title\": {\"$match\": \"red\"}}";
        String blue = "{\"title\": {\"$match\": \"blue\"}}";
        String cheap = "{\"price\": {\"$lte\": 3}}";
        String notRed = "{\"$not\": " + red + '}';
        assertThat(ids("{\"filter\": " + red + '}', 0)).containsExactlyInAnyOrder(redId, "both");
        assertThat(ids("{\"filter\": " + notRed + '}', 0)).containsExactlyInAnyOrder(blueId, "missing", "null", "number", "other", "numbers", emptyId);
        assertThat(ids("{\"filter\": {\"$nor\": [" + red + ", " + blue + "]}}", 0)).containsExactlyInAnyOrder("missing", "null", "number", "numbers", emptyId);
        assertThat(ids("{\"filter\": {\"price\": {\"$lte\": 3}, \"$not\": " + red + "}}", 0)).containsExactlyInAnyOrder(blueId, "missing");
        assertThat(ids("{\"filter\": {\"$not\": {\"$and\": [" + red + ", " + cheap + "]}}}", 0))
        .containsExactlyInAnyOrder(blueId, "missing", "null", "number", "both", "other", "numbers", emptyId);
        assertThat(ids("{\"filter\": {\"$not\": {\"$or\": [" + red + ", " + cheap + "]}}}", 0))
        .containsExactlyInAnyOrder("null", "number", "other", "numbers", emptyId);

        String not = "{\"filter\": {\"$not\": {\"title\": {\"$match\": ";
        for (String query : List.of("{\"query\": \"rod\", \"fuzzy\": {}}", "{\"query\": \"re\", \"prefix\": true}"))
            assertThat(ids(not + query + "}}}}", 0)).as(query).containsExactlyInAnyOrder(blueId, "missing", "null", "number", "other", "numbers", emptyId);
        assertThat(ids(not + "{\"query\": \"red blue\", \"matchCriteria\": \"any\"}}}}}", 0))
        .containsExactlyInAnyOrder("missing", "null", "number", "numbers", emptyId);
        assertThat(ids(not + "{\"query\": \"red blue\", \"matchCriteria\": \"all\"}}}}}", 0))
        .containsExactlyInAnyOrder(redId, blueId, "missing", "null", "number", "other", "numbers", emptyId);
        assertThat(ids("{\"filter\": {\"title\": {\"$match\": \"the and\"}}}", 0)).isEmpty();
        assertThat(ids(not + "\"the and\"}}}}", 0)).containsExactlyInAnyOrder(redId, blueId, "missing", "null", "number", "both", "other", "numbers", emptyId);

        assertThat(ids("{\"filter\": " + notRed + ", \"sort\": {\"price\": 1}}", 0))
        .containsExactly(blueId, "missing", "null", "number", "other", "numbers", emptyId);
        assertThat(ids("{\"filter\": " + notRed + ", \"sort\": {\"$search\": {\"query\": \"blue\", \"path\": \"title\"}}}", 10)).containsExactly(blueId, "other");
    }

    private static final String MIXED_ANALYZERS = "{'text_paths': 'title, body, tags', 'index_analyzer.title': 'english', " +
                                                  "'index_analyzer.body': 'standard', 'index_analyzer.tags': 'whitespace', 'typing_paths': 'title'}";
    /** All paths with positions, some and none. */
    private static final List<String> PHRASE_PATHS = List.of("", ", 'phrase_paths': 'body'", ", 'phrase_paths': ''");

    private static String withOption(String options, String option)
    {
        return options.substring(0, options.length() - 1) + option + '}';
    }

    @Test
    public void testPhraseWithDifferentAnalyzers() throws Throwable
    {
        for (String option : PHRASE_PATHS)
            checkPhraseWithDifferentAnalyzers(withOption(MIXED_ANALYZERS, option));
    }

    private void checkPhraseWithDifferentAnalyzers(String options) throws Throwable
    {
        createTableWithIndex(options);
        String title = "{\"title\": \"red shoe\", \"price\": 1, \"sku\": \"old\"}";
        String reversed = "{\"title\": \"shoes red\", \"price\": 1, \"sku\": \"old\"}";
        String body = "{\"body\": \"red shoes\", \"price\": 2, \"sku\": \"old\"}";
        createRows(Map.of("a", title, "b", reversed, "c", body,
                          "split", "{\"title\": \"red\", \"body\": \"shoes\", \"price\": 3, \"sku\": \"new\"}",
                          "singular", "{\"body\": \"red shoe\", \"price\": 4, \"sku\": \"old\"}",
                          "gap", "{\"title\": \"red running shoes\", \"price\": 5, \"sku\": \"old\"}"));
        assertPhrases("a", "b", "c");
        flush();
        createRows(Map.of("a", reversed, "b", title, "d", body));
        execute("DELETE FROM %s WHERE id = 'c'");
        runThenFlushThenCompact(() -> assertPhrases("b", "a", "d"));
    }

    private void assertPhrases(String title, String reversed, String body)
    {
        String phrase = "{\"title, body\": {\"$phrase\": \"red shoes\"}}";
        assertThat(ids("{\"filter\": {\"title\": {\"$phrase\": \"red shoes\"}}}", 0)).containsExactly(title);
        assertThat(ids("{\"filter\": " + phrase + '}', 0)).containsExactlyInAnyOrder(title, body);
        assertThat(ids("{\"filter\": {\"$not\": " + phrase + "}}", 0)).containsExactlyInAnyOrder(reversed, "split", "singular", "gap");
        assertThat(ids("{\"filter\": {\"title, body\": {\"$phrase\": {\"query\": \"red shoes\", \"slop\": 1}}}}", 0)).containsExactlyInAnyOrder(title, body, "gap");
        assertThat(ids("{\"filter\": {\"$and\": [" + phrase + ", {\"price\": 1}]}}", 0)).containsExactly(title);
        assertThat(ids("{\"filter\": {\"$or\": [" + phrase + ", {\"price\": 4}]}}", 0)).containsExactlyInAnyOrder(title, body, "singular");
        assertThat(ids("{\"filter\": {\"$or\": [" + phrase + ", {\"$not\": {\"sku\": {\"$like\": \"_ld\"}}}]}}", 0)).containsExactlyInAnyOrder(title, body, "split");
    }

    /**
     * The words of a wide phrase can be in two strings of an array. Only in the document is it known that they aren't in one.
     */
    @Test
    public void testWidePhrasesInAnArray() throws Throwable
    {
        for (String option : List.of("", ", 'phrase_paths': ''"))
        {
            createTableWithIndex("{'text_paths': 'title', 'index_analyzer': 'english'" + option + '}');
            createRows(Map.of("array", "{\"title\": [\"red\", \"shoes\"]}", "string", "{\"title\": \"red" + " the".repeat(255) + " shoes\"}", "near", "{\"title\": [\"x\", \"red the shoes\"]}"));
            beforeAndAfterFlush(() -> {
                for (int width : new int[]{ 254, 255, 256, 257 })
                {
                    String phrase = "{\"title\": {\"$phrase\": {\"query\": \"red" + " the".repeat(width - 101) + " shoes\", \"slop\": 100}}}";
                    List<String> expected = width < 256 ? List.of() : List.of("string");
                    assertThat(ids("{\"filter\": " + phrase + '}', 0)).as("%s", width).isEqualTo(expected);
                    assertThat(ids("{\"filter\": {\"$not\": " + phrase + "}}", 0)).as("%s", width).containsExactlyInAnyOrder(width < 256 ? new String[]{ "array", "string", "near" } : new String[]{ "array", "near" });
                    assertThat(executeSearch(select("{\"filter\": " + phrase + '}', 0).replace("id, doc, note", "count(*)")).one().getLong("count")).isEqualTo(expected.size());
                }
            });
        }
    }

    @Test
    public void testPagesWithoutAPhrase() throws Throwable
    {
        createTableWithIndex("{'text_paths': 'title, body'}");
        for (int i = 0; i < 8; i++)
        {
            String title = i % 2 == 0 ? "red shoes" : "shoes red";
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"price\": " + i + ", \"title\": \"" + title + "\", \"body\": \"sale" + " x".repeat(i) + "\"}");
        }
        createRows(Map.of("missing", "{\"price\": 8, \"body\": \"sale x x x x x x x x\"}"));
        String filter = "{\"filter\": {\"$not\": {\"title\": {\"$phrase\": \"red shoes\"}}}";
        String ascending = select(filter + ", \"sort\": {\"price\": 1}}", 0);
        String descending = select(filter + ", \"sort\": {\"price\": -1}}", 0);
        String ranked = select(filter + ", \"sort\": {\"$search\": {\"query\": \"sale\", \"path\": \"body\"}}}", 10);
        beforeAndAfterFlush(() -> {
            assertThat(ids(filter + '}', 0)).containsExactlyInAnyOrder("k1", "k3", "k5", "k7", "missing");
            for (int size : new int[]{ 1, 2, 10 })
            {
                assertThat(idsOfPages(ascending, size)).containsExactly("k1", "k3", "k5", "k7", "missing");
                assertThat(idsOfPages(descending, size)).containsExactly("missing", "k7", "k5", "k3", "k1");
                assertThat(idsOfPages(ranked, size)).containsExactly("k1", "k3", "k5", "k7", "missing");
            }
        });
    }

    @Test
    public void testFewRowsWithoutAPhrase() throws Throwable
    {
        createTenants();
        createRows(Map.of("ordered", "{\"tenant\": \"small\", \"title\": \"red shoes\"}",
                          "reversed", "{\"tenant\": \"small\", \"title\": \"shoes red\"}"));
        String expression = "{\"filter\": {\"tenant\": \"small\", \"$not\": {\"title\": {\"$phrase\": \"red shoes\"}}}, " +
                            "\"sort\": {\"$search\": {\"query\": \"shoe\", \"path\": \"title\", \"prefix\": true, \"maxExpansions\": 1}}}";
        NarrowSearches.readRows();
        try
        {
            beforeAndAfterFlush(() -> assertThat(ids(expression, 10)).containsExactlyInAnyOrder("small0", "small1", "small2", "small3", "reversed"));
        }
        finally
        {
            NarrowSearches.reset();
        }
    }

    @Test
    public void testLimitOfAPhrase() throws Throwable
    {
        createTableWithIndex("{'text_paths': 'title', 'phrase_paths': ''}");
        for (int i = 0; i < 40; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"title\": \"shoes red\"}");
        String phrase = "{\"match_phrase\":{\"title\":\"red shoes\"}}";
        String query = select("{\"query\":{\"bool\":{\"filter\":" + phrase + "}}}", 0);
        String negated = select("{\"query\":{\"bool\":{\"must_not\":" + phrase + "}}}", 0);
        assertThat(executeNetWithPaging(query, 50).all()).isEmpty();
        assertThat(executeNetWithPaging(negated, 50).all()).hasSize(40);
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 100_000))
        {
            assertThatThrownBy(() -> executeNetWithPaging(query, 50).all()).isInstanceOf(InvalidQueryException.class).hasMessageContaining("too expensive").hasMessageContaining("all words of the phrase");
            assertThatThrownBy(() -> executeNetWithPaging(negated, 50).all()).isInstanceOf(InvalidQueryException.class).hasMessageContaining("too expensive").hasMessageContaining("doesn't have the phrase");
        }

        createTableWithIndex("{'text_paths': 'title'}");
        for (int i = 0; i < 40; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"title\": \"shoes red\"}");
        String withPositions = select("{\"query\":{\"bool\":{\"filter\":" + phrase + "}}}", 0);
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 100_000))
        {
            assertThat(executeNetWithPaging(withPositions, 50).all()).isEmpty();
        }
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 100))
        {
            assertThatThrownBy(() -> executeNetWithPaging(withPositions, 50).all()).isInstanceOf(InvalidQueryException.class).hasMessageContaining("too expensive").hasMessageContaining("places of the words");
        }

        // the positions of a word are gone through for each time that the phrase has it
        createTableWithIndex("{'text_paths': 'title'}");
        for (int i = 0; i < 4; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"title\": \"" + "x ".repeat(2000) + "z y\"}");
        String once = select("{\"query\":{\"bool\":{\"filter\":{\"match_phrase\":{\"title\":\"x y\"}}}}}", 0);
        String often = select("{\"query\":{\"bool\":{\"filter\":{\"match_phrase\":{\"title\":\"" + "x ".repeat(100) + "y\"}}}}}", 0);
        beforeAndAfterFlush(() -> {
            assertThat(executeNetWithPaging(often, 50).all()).isEmpty();
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 100_000))
            {
                assertThat(executeNetWithPaging(once, 50).all()).isEmpty();
                assertThatThrownBy(() -> executeNetWithPaging(often, 50).all()).isInstanceOf(InvalidQueryException.class).hasMessageContaining("too expensive");
            }
        });
    }

    @Test
    public void testLimitOfWordsInAFilter()
    {
        for (int words : new int[]{ 0, 4096 })
        {
            createTableWithIndex("{'text_paths': 'title', 'phrase_paths': ''}");
            String phrase = select("{\"query\":{\"bool\":{\"filter\":{\"match_phrase\":{\"title\":\"red shoes\"}}}}}", 0);
            String match = select("{\"query\":{\"bool\":{\"filter\":{\"match\":{\"title\":{\"query\":\"red shoes\",\"operator\":\"and\"}}},\"must_not\":{\"wildcard\":{\"sku\":\"?ld\"}}}}}", 0);
            String document = "{\"title\": \"shoes red" + " x".repeat(words) + "\", \"sku\": \"new\"}";
            for (int i = 0; i < 16; i++)
                execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, document);
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 500_000))
            {
                if (words == 0)
                {
                    assertThat(executeNetWithPaging(phrase, 20).all()).isEmpty();
                    assertThat(executeNetWithPaging(match, 20).all()).hasSize(16);
                }
                else
                {
                    for (String select : List.of(phrase, match))
                        assertThatThrownBy(() -> executeNetWithPaging(select, 20).all()).isInstanceOf(InvalidQueryException.class).hasMessageContaining("too expensive");
                }
            }
        }
    }

    @Test
    public void testMatchWithDifferentAnalyzers() throws Throwable
    {
        createTableWithIndex(MIXED_ANALYZERS);
        createRows(Map.of("split", "{\"title\": \"shoe\", \"body\": \"red\", \"tags\": \"running\"}",
                          "whole", "{\"title\": \"running\", \"body\": \"shoes\", \"tags\": \"red foo-bar\"}",
                          "wrong", "{\"title\": \"red run\", \"body\": \"shoe\"}",
                          "parts", "{\"title\": \"foo\", \"body\": \"bar the\"}",
                          "half", "{\"title\": \"foo\", \"body\": \"who\", \"tags\": \"bar\"}",
                          "both", "{\"tags\": \"the and\"}"));

        String match = "{\"filter\": {\"title, body, tags\": {\"$match\": ";
        runThenFlushThenCompact(() -> {
            assertThat(ids(match + "{\"query\": \"red running shoes\", \"matchCriteria\": \"all\"}}}}", 0)).containsExactlyInAnyOrder("split", "whole");
            assertThat(ids(match + "\"the red shoes\"}}}", 0)).containsExactlyInAnyOrder("split", "whole");
            assertThat(ids(match + "\"the\"}}}", 0)).containsExactlyInAnyOrder("parts", "both");
            assertThat(ids(match + "\"the who\"}}}", 0)).containsExactly("half");
            assertThat(ids(match + "\"the and\"}}}", 0)).containsExactly("both");
            assertThat(ids(match + "\"foo-bar\"}}}", 0)).containsExactlyInAnyOrder("whole", "parts");
            assertThat(ids(match + "{\"query\": \"the shoes\", \"matchCriteria\": \"any\"}}}}", 0)).containsExactlyInAnyOrder("split", "whole", "parts", "both");
            assertThat(ids(match + "{\"query\": \"red runn\", \"prefix\": true}}}}", 0)).containsExactlyInAnyOrder("split", "whole");
            assertThat(ids("{\"sort\": {\"$search\": {\"query\": \"the red running shoes foo-bar\", \"matchCriteria\": \"all\", " +
                           "\"path\": {\"title\": 3, \"body\": 2, \"tags\": 1}}}}", 10)).containsExactly("whole");
        });
    }

    @Test
    public void testPatternsOfWords() throws Throwable
    {
        createTableWithIndex(MIXED_ANALYZERS);
        createRows(Map.of("base", "{\"title\": \"Databases\", \"body\": \"red\", \"n\": 1}",
                          "data", "{\"title\": \"red\", \"body\": \"a DATABASE of data\", \"n\": 2}",
                          "case", "{\"tags\": \"DataBase 50%\", \"n\": 3}",
                          "list", "{\"body\": [\"blue\", 7, \"rebased\"], \"n\": 4}",
                          "two", "{\"body\": \"data base\", \"n\": 5}",
                          "none", "{\"n\": 6}"));

        String match = "{\"$match\": {\"like\": ";
        runThenFlushThenCompact(() -> {
            assertThat(ids("{\"filter\": {\"body\": " + match + "\"%base%\"}}}}", 0)).containsExactlyInAnyOrder("data", "list", "two");
            assertThat(ids("{\"filter\": {\"body\": " + match + "\"%Tabase\"}}}}", 0)).containsExactly("data");
            // the ending is off, and one path has its words as they are written
            assertThat(ids("{\"filter\": {\"title\": " + match + "\"d%bases\"}}}}", 0)).isEmpty();
            assertThat(ids("{\"filter\": {\"title, body, tags\": " + match + "\"Datab%\"}}}}", 0)).containsExactlyInAnyOrder("base", "data");
            assertThat(ids("{\"filter\": {\"title, body, tags\": " + match + "\"Data%as%\"}}}}", 0)).containsExactlyInAnyOrder("base", "data", "case");
            assertThat(ids("{\"filter\": {\"tags\": " + match + "\"%!%\", \"escape\": \"!\"}}}}", 0)).containsExactly("case");
            assertThat(ids("{\"filter\": {\"body\": " + match + "\"base\"}}}}", 0)).containsExactly("two");
            assertThat(ids("{\"filter\": {\"body\": " + match + "\"%x%\"}}}}", 0)).isEmpty();
            assertThat(ids("{\"filter\": {\"n\": 5, \"body\": " + match + "\"%base%\"}}}}", 0)).containsExactly("two");
            assertThat(ids("{\"filter\": {\"n\": 5, \"$not\": {\"body\": " + match + "\"%base%\"}}}}}", 0)).isEmpty();
            assertThat(ids("{\"filter\": {\"$or\": [{\"n\": 9, \"body\": " + match + "\"%base%\"}}}, {\"n\": 1}]}}", 0)).containsExactly("base");
            assertThat(ids("{\"filter\": {\"$not\": {\"body\": " + match + "\"%base%\"}}}}}", 0)).containsExactlyInAnyOrder("base", "case", "none");
            assertThat(ids("{\"filter\": {\"n\": {\"$gt\": 2}, \"body\": " + match + "\"%base%\"}}}, \"sort\": {\"n\": -1}}", 0)).containsExactly("two", "list");
            assertThat(ids("{\"filter\": {\"body\": " + match + "\"%base%\"}}}, \"sort\": {\"$search\": {\"query\": \"blue\", \"path\": \"body\"}}}", 5)).containsExactly("list");
        });
    }

    @Test
    public void testLettersOfPatterns() throws Throwable
    {
        createTableWithIndex("{'text_paths': 'title, body, whole', 'index_analyzer.title': 'whitespace', 'index_analyzer.whole': '{\"tokenizer\": {\"name\": \"keyword\"}}', " +
                             "'index_analyzer.body': '{\"tokenizer\": {\"name\": \"standard\"}, \"filters\": [{\"name\": \"lowercase\"}, {\"name\": \"asciifolding\"}]}'}");
        createRows(Map.of("wide", "{\"title\": \"\uD83D\uDE00x \u00E9\", \"n\": 1}",
                          "street", "{\"body\": \"Hauptstra\u00DFe\", \"n\": 2}",
                          "long", "{\"whole\": \"" + "x".repeat(1100) + "\", \"n\": 3}"));
        runThenFlushThenCompact(() -> {
            assertThat(ids("{\"filter\": {\"title\": {\"$match\": {\"like\": \"_x\"}}}}", 0)).containsExactly("wide");
            assertThat(ids("{\"filter\": {\"title\": {\"$match\": {\"like\": \"_\"}}}}", 0)).containsExactly("wide");
            // it is too long for the index
            assertThat(ids("{\"filter\": {\"whole\": {\"$match\": {\"like\": \"x%\"}}}}", 0)).isEmpty();
            assertThat(ids("{\"filter\": {\"whole\": {\"$match\": {\"like\": \"%\"}}}}", 0)).isEmpty();
            // the pattern has one letter where the word has two
            assertThat(ids("{\"filter\": {\"body\": {\"$match\": {\"like\": \"%STRA\u00DF_\"}}}}", 0)).containsExactly("street");
        });
    }

    @Test
    public void testRegularExpressionsOfWords() throws Throwable
    {
        createTableWithIndex("{'text_paths': 'title, attr.*'}");
        createRows(Map.of("code", "{\"title\": \"Error404 on disk\", \"n\": 1}",
                          "two", "{\"title\": \"disk full\", \"attr\": {\"a\": \"err500\"}, \"n\": 2}",
                          "member", "{\"attr\": {\"b\": \"error404\"}, \"n\": 3}",
                          "none", "{\"n\": 4}"));
        String regex = "{\"$match\": {\"regex\": ";
        runThenFlushThenCompact(() -> {
            assertFound("title", regex + "\"err(or)?[0-9]{3}\"}}", "code");
            assertFound("title, attr.a", regex + "\"err(or)?[0-9]{3}\"}}", "code", "two");
            // the words are in small letters
            assertFound("title", regex + "\"Err.*\"}}");
            assertFound("title", regex + "\"err.*\"}}", "code");
            // one whole word
            assertFound("title", regex + "\"rror\"}}");
            assertFound("title", regex + "\"\"}}");
            assertFound("title", regex + "\"disk full\"}}");
            assertFound("title", regex + "\".*\"}}", "code", "two");
            // no word is empty
            assertFound("title", regex + "\"(on)?\"}}", "code");
            assertFound("attr.a", regex + "\"(on)?\"}}");
            assertFound("attr.b", regex + "\".*\"}}", "member");
            assertFound("title", regex + "\"[^\\\\w\\\\W]\"}}");
            assertThat(ids("{\"filter\": {\"$not\": {\"title\": " + regex + "\".*k\"}}}}}", 0)).containsExactlyInAnyOrder("member", "none");
            assertThat(ids("{\"filter\": {\"title\": " + regex + "\"di.k\"}}}, \"sort\": {\"n\": -1}}", 0)).containsExactly("two", "code");
        });
    }

    @Test
    public void testRandomRegularExpressionsOfWords() throws Throwable
    {
        Random random = new Random(5);
        createTableWithIndex("{'text_paths': 'title, attr.*'}");
        Map<String, List<List<String>>> rows = new HashMap<>();
        for (int i = 0; i < 200; i++)
        {
            if (i == 100)
                flush();
            List<List<String>> values = new ArrayList<>();
            for (int j = 0; j < 3; j++)
            {
                List<String> words = new ArrayList<>();
                for (int k = random.nextInt(3); k > 0; k--)
                    words.add(IntStream.rangeClosed(0, random.nextInt(4)).mapToObj(l -> "ab1".substring(random.nextInt(3)).substring(0, 1)).collect(Collectors.joining()));
                values.add(words);
            }
            String id = "k" + random.nextInt(120);
            rows.put(id, values);
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", id, String.format("{\"title\": \"%s\", \"attr\": {\"a\": \"%s\", \"ab\": \"%s\"}}",
                                                                                values.stream().map(words -> String.join(" ", words)).toArray()));
        }
        String[] parts = { "a", "b", "1", ".", "[ab]", "[^a]", "\\\\d", "a*", "(b|1a)", "(ab)?", ".*", "b+" };
        String[] paths = { "title", "attr.a", "attr.ab" };
        runThenFlushThenCompact(() -> {
            for (int i = 0; i < 100; i++)
            {
                String regex = IntStream.rangeClosed(0, random.nextInt(4)).mapToObj(j -> parts[random.nextInt(parts.length)]).collect(Collectors.joining());
                Pattern pattern = Pattern.compile(regex.replace("\\\\", "\\"));
                int path = random.nextInt(paths.length);
                Set<String> expected = rows.entrySet().stream().filter(row -> row.getValue().get(path).stream().anyMatch(word -> pattern.matcher(word).matches())).map(Map.Entry::getKey).collect(Collectors.toSet());
                String filter = "{\"" + paths[path] + "\": {\"$match\": {\"regex\": \"" + regex + "\"}}}";
                assertThat(ids("{\"filter\": " + filter + '}', 0)).as(filter).containsExactlyInAnyOrderElementsOf(expected);
                Set<String> others = new TreeSet<>(rows.keySet());
                others.removeAll(expected);
                String not = i % 2 == 0 ? "{\"$not\": " + filter + '}' : "{\"$nor\": [" + filter + "]}";
                assertThat(ids("{\"filter\": " + not + '}', 0)).as(not).containsExactlyInAnyOrderElementsOf(others);
            }
        });
    }

    @Test
    public void testTokenRegexParityWithJsonRegex() throws Throwable
    {
        for (String analyzer : new String[]{ "standard", "english" })
        {
            createTableWithIndex("{'text_paths': 'title', 'index_analyzer.title': '" + analyzer + "'}");
            createIndex("CREATE INDEX ON %s (note) USING 'sai' WITH OPTIONS = {'index_analyzer': '" + analyzer + "'}");

            Map<String, String> texts = new LinkedHashMap<>();
            texts.put("code", "Error404 on disk");
            texts.put("two", "disk full err500");
            texts.put("mixed", "Running Shoes error202");
            texts.put("unicode", "Caf\u00e9 na\u00efve \uD83D\uDE00x");
            texts.put("short", "a on");
            texts.put("punct", "!!!");
            texts.put("empty", "");
            texts.put("none", null);

            for (Map.Entry<String, String> entry : texts.entrySet())
            {
                String id = entry.getKey();
                String text = entry.getValue();
                if (text == null)
                    execute("INSERT INTO %s (id, doc) VALUES (?, ?)", id, "{\"n\": 1}");
                else
                    execute("INSERT INTO %s (id, doc, note) VALUES (?, ?, ?)", id, "{\"title\": \"" + text + "\"}", text);
            }

            String[] regexes = {
                "err(or)?[0-9]{3}", "err.*", "Err.*", "ERR.*",
                "di.k", "rror", "disk full",
                "", ".*", ".+", "a?", "(on)?", "[^\\w\\W]",
                "shoe.*", "shoes", "run.*", "running",
                "caf.*", "Caf.*", ".*\\d{3}", "[a-z]{2}"
            };

            runThenFlushThenCompact(() -> {
                for (String regex : regexes)
                {
                    String escaped = regex.replace("\\", "\\\\").replace("\"", "\\\"");
                    String jsonFilter = "{\"title\": {\"$match\": {\"regex\": \"" + escaped + "\"}}}";
                    List<String> jsonPositive = ids("{\"filter\": " + jsonFilter + '}', 0);
                    List<String> cqlPositive = new ArrayList<>();
                    for (UntypedResultSet.Row row : execute("SELECT id FROM %s WHERE note TOKEN_REGEX ?", regex))
                        cqlPositive.add(row.getString("id"));
                    assertThat(cqlPositive).as(analyzer + " TOKEN_REGEX " + regex).containsExactlyInAnyOrderElementsOf(jsonPositive);

                    List<String> jsonNegated = ids("{\"filter\": {\"$not\": " + jsonFilter + "}}", 0);
                    List<String> cqlNegated = new ArrayList<>();
                    for (UntypedResultSet.Row row : execute("SELECT id FROM %s WHERE NOT (note TOKEN_REGEX ?)", regex))
                        cqlNegated.add(row.getString("id"));
                    assertThat(cqlNegated).as(analyzer + " NOT TOKEN_REGEX " + regex).containsExactlyInAnyOrderElementsOf(jsonNegated);
                }
            });
        }
    }

    @Test
    public void testTokenFuzzyParityWithJsonNear() throws Throwable
    {
        String[] texts = { "Error404 on disk", "Running Shoes error202", "Caf\u00e9 na\u00efve \uD83D\uDE00x", "a on", "!!!", "", "run-time 42", "ab cd" };
        for (String analyzer : new String[]{ "standard", "english" })
        {
            createTableWithIndex("{'text_paths': 'title', 'index_analyzer.title': '" + analyzer + "'}");
            createIndex("CREATE INDEX ON %s (note) USING 'sai' WITH OPTIONS = {'index_analyzer': '" + analyzer + "'}");
            for (int i = 0; i < texts.length; i++)
                execute("INSERT INTO %s (id, doc, note) VALUES (?, ?, ?)", "k" + i, "{\"title\": \"" + texts[i] + "\"}", texts[i]);
            execute("INSERT INTO %s (id, doc) VALUES ('none', '{}')");

            runThenFlushThenCompact(() -> {
                for (String text : new String[]{ "Shoes", "shose", "running", "runing", "run", "error40", "CAFE", "ab", "x", "disc", "43" })
                {
                    for (int edits = 0; edits <= 2; edits++)
                    {
                        String filter = "{\"title\": {\"$match\": {\"near\": \"" + text + "\", \"maxEdits\": " + edits + "}}}";
                        String condition = "note TOKEN_FUZZY '" + text + "'~" + edits;
                        assertThat(ids("{\"filter\": " + filter + '}', 0)).as(analyzer + ' ' + condition)
                                                                         .containsExactlyInAnyOrderElementsOf(idsOf(condition));
                        assertThat(ids("{\"filter\": {\"$not\": " + filter + "}}", 0)).as(analyzer + " NOT " + condition)
                                                                                     .containsExactlyInAnyOrderElementsOf(idsOf("NOT (" + condition + ')'));
                    }
                }
            });
        }
    }

    /**
     * A character filter changes the text before its words are cut, and also the one of the search.
     */
    @Test
    public void testNearWithFilters() throws Throwable
    {
        String html = "{\"tokenizer\": {\"name\": \"keyword\"}, \"filters\": [{\"name\": \"lowercase\"}, {\"name\": \"porterstem\"}], \"charFilters\": [{\"name\": \"htmlstrip\"}]}";
        String prefixes = "{\"tokenizer\": {\"name\": \"standard\"}, \"filters\": [{\"name\": \"edgengram\", \"args\": {\"minGramSize\": \"1\", \"maxGramSize\": \"4\"}}]}";
        createTableWithIndex("{'text_paths': 'html, prefixes', 'index_analyzer.html': '" + html + "', 'index_analyzer.prefixes': '" + prefixes + "'}");
        execute("INSERT INTO %s (id, doc) VALUES ('hello', '{\"html\": \"he<b>ll</b>o\", \"prefixes\": \"shoe\"}')");
        execute("INSERT INTO %s (id, doc) VALUES ('run', '{\"html\": \"<i>run</i>ning\"}')");
        for (String text : new String[]{ "hello", "he<b>ll</b>o", "<i>HELLO</i>" })
            assertThat(ids("{\"filter\": {\"html\": {\"$match\": {\"near\": \"" + text + "\", \"maxEdits\": 0}}}}", 0)).as(text).containsExactly("hello");
        assertThat(ids("{\"filter\": {\"html\": {\"$match\": {\"near\": \"<i>run</i>ning\", \"maxEdits\": 0}}}}", 0)).isEmpty();
        // several words at one place
        assertThatThrownBy(() -> ids("{\"filter\": {\"prefixes\": {\"$match\": {\"near\": \"shoe\"}}}}", 0)).hasMessageContaining("doesn't make one word");
    }

    @Test
    public void testOrderByAWordAsWritten() throws Throwable
    {
        createTableWithIndex("{'text_paths': 'title'}");
        execute("INSERT INTO %s (id, doc) VALUES ('one', '{\"title\": \"Red shoes\"}')");
        execute("INSERT INTO %s (id, doc) VALUES ('two', '{\"title\": \"red RED\"}')");
        runThenFlushThenCompact(() -> {
            assertThat(ids("{\"sort\": {\"$search\": {\"word\": \"red\", \"path\": \"title\"}}}", 10)).containsExactly("two", "one");
            assertThat(ids("{\"sort\": {\"$search\": {\"word\": \"Red\", \"path\": \"title\"}}}", 10)).isEmpty();
        });
    }

    private List<String> idsOf(String condition) throws Throwable
    {
        List<String> ids = new ArrayList<>();
        for (UntypedResultSet.Row row : execute("SELECT id FROM %s WHERE " + condition))
            ids.add(row.getString("id"));
        return ids;
    }

    /**
     * The words are compared once, although the order comes to the rows in any order.
     */
    @Test
    public void testPatternBesideAnOrder() throws Exception
    {
        createTableWithIndex("{'text_paths': 'title'}");
        int rows = 20_000;
        // nearly all rows with one of the conditions don't have the other
        for (int i = 0; i < rows; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"title\": \"" + (i % 2 == 0 || i % 1000 == 1 ? "even" : "odd") + i % 200 + "\", \"odd\": " + i % 2 + ", \"n\": " + i * 7919 % rows + '}');
        flush();
        try (WithProperties limit = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 750_000))
        {
            assertThat(page(select("{\"filter\": {\"odd\": 1, \"title\": {\"$match\": {\"like\": \"%e%\"}}}, \"sort\": {\"n\": -1}}", 0), 20, null)).hasSize(20);
        }
    }

    @Test
    public void testAnyWord() throws Throwable
    {
        createTableWithIndex("{'text_paths': 'title, body', 'index_analyzer': 'english'}");
        Map<String, String> rows = new HashMap<>(Map.of("title", "{\"title\": \"red\", \"n\": 1}", "body", "{\"title\": \"the\", \"body\": [7, \"-\", \"blue\"], \"n\": 2}", "both", "{\"title\": \"red\", \"body\": \"blue\", \"n\": 3}",
                                                        "stop", "{\"title\": \"the and\", \"n\": 4}", "empty", "{\"title\": \"\", \"body\": 7, \"n\": 5}", "none", "{\"n\": 6}"));
        // so that few of the rows have the path
        for (int i = 0; i < 100; i++)
            rows.put("other" + i, "{\"n\": 7, \"title\": \"red" + i + "\"}");
        createRows(rows);
        execute("INSERT INTO %s (id, doc) VALUES ('was', '{\"body\": \"blue\"}')");
        execute("DELETE FROM %s WHERE id = 'was'");

        String any = "{\"$match\": {\"like\": \"%\"}}";
        runThenFlushThenCompact(() -> {
            assertThat(ids("{\"filter\": {\"body\": " + any + "}}", 0)).containsExactlyInAnyOrder("body", "both");
            assertThat(ids("{\"filter\": {\"title\": " + any + "}}", 0)).hasSize(102).contains("title", "both").doesNotContain("body", "stop", "empty", "none");
            assertThat(ids("{\"filter\": {\"n\": {\"$lt\": 7}, \"title, body\": " + any + "}}", 0)).containsExactlyInAnyOrder("title", "body", "both");
            assertThat(ids("{\"filter\": {\"n\": {\"$lt\": 7}, \"$not\": {\"title, body\": " + any + "}}, \"sort\": {\"n\": 1}}", 0)).containsExactly("stop", "empty", "none");
        });
    }

    private void assertFound(String path, String operand, String... ids)
    {
        assertThat(ids("{\"filter\": {\"" + path + "\": " + operand + "}}", 0)).as(path + ' ' + operand).containsExactlyInAnyOrder(ids);
    }

    /**
     * The words of all members are in one field, and each search looks at those of one member.
     */
    @Test
    public void testMembersOfAnObject() throws Throwable
    {
        createTableWithIndex("{'text_paths': 'attr.*, attr.own, title', 'index_analyzer.attr.*': 'english', 'typing_paths': 'attr.*', 'index_analyzer.attr.own': 'whitespace'}");
        createRows(Map.of("color", "{\"attr\": {\"color\": \"dark red shoes\", \"color2\": \"blue\"}, \"n\": 1}",
                          "other", "{\"attr\": {\"color2\": \"red\", \"colo\": \"r red\", \"\": \"red\"}, \"n\": 2}",
                          "names", "{\"attr\": {\"a.b\": \"red\", \"color\\u0000red\": \"red\", \"co\\u0001lor\": \"green\", \"7\": \"seven\"}, \"n\": 3}",
                          "own", "{\"attr\": {\"own\": \"Running\", \"list\": [\"red\", 7, \"dark blue\"], \"color\": \"the\"}, \"n\": 4}",
                          "none", "{\"attr\": \"red\", \"title\": \"red\", \"n\": 5}",
                          "deep", "{\"attr\": {\"color\": {\"x\": \"red\"}, \"size\": 7, \"7%_\": \"red\"}, \"n\": 6}"));
        runThenFlushThenCompact(() -> {
            assertFound("attr.color", "{\"$match\": \"red\"}", "color");
            assertFound("attr.color2", "{\"$match\": \"red\"}", "other");
            assertFound("attr.colo", "{\"$match\": \"red\"}", "other");
            assertFound("attr.", "{\"$match\": \"red\"}", "other");
            assertFound("attr.a&.b", "{\"$match\": \"red\"}", "names");
            assertFound("attr.color\\u0000red", "{\"$match\": \"red\"}", "names");
            assertFound("attr.co\\u0001lor", "{\"$match\": \"red\"}");
            assertFound("attr.co\\u0001lor", "{\"$match\": {\"like\": \"%\"}}", "names");
            assertFound("attr.7", "{\"$match\": \"seven\"}", "names");
            assertFound("attr.list", "{\"$match\": \"red blue\"}", "own");
            assertFound("attr.nobody", "{\"$match\": \"red\"}");

            // the analyzer of the path, and no edit of the name
            assertFound("attr.color", "{\"$match\": \"shoe\"}", "color");
            assertFound("attr.color", "{\"$match\": {\"query\": \"shoos\", \"fuzzy\": {\"maxEdits\": 1}}}", "color");
            assertFound("attr.color3", "{\"$match\": {\"query\": \"blue\", \"fuzzy\": {\"prefixLength\": 0}}}");
            assertFound("attr.color2", "{\"$match\": {\"query\": \"glue\", \"fuzzy\": {\"prefixLength\": 0}}}", "color");
            assertFound("attr.color", "{\"$match\": {\"query\": \"red sho\", \"prefix\": true}}", "color");
            assertFound("attr.color", "{\"$match\": {\"query\": \"d\", \"prefix\": true}}", "color");
            assertFound("attr.color", "{\"$match\": {\"like\": \"%a_k\"}}", "color");
            assertFound("attr.colo", "{\"$match\": {\"like\": \"%2%\"}}");
            assertFound("attr.color", "{\"$match\": {\"like\": \"%\"}}", "color");
            assertFound("attr.color", "{\"$phrase\": \"red shoes\"}", "color");
            assertFound("attr.color", "{\"$phrase\": \"dark shoes\"}");
            assertFound("attr.list", "{\"$phrase\": \"dark blue\"}", "own");

            // only the field for typing has the whole word
            assertFound("attr.color", "{\"$match\": {\"query\": \"shoes\", \"prefix\": true}}", "color");
            assertThat(ids("{\"sort\": {\"$search\": {\"query\": \"shoes\", \"path\": \"attr.color\", \"prefix\": true}}}", 10)).containsExactly("color");
            // letters that mean something in a pattern
            assertFound("attr.7%_", "{\"$match\": {\"like\": \"%e_\"}}", "deep");
            assertFound("attr.7ab", "{\"$match\": {\"like\": \"%e_\"}}");

            // a path by itself has its own analyzer
            assertFound("attr.own", "{\"$match\": \"Running\"}", "own");
            assertFound("attr.own", "{\"$match\": \"run\"}");
            assertFound("title, attr.color, attr.color2, attr.own", "{\"$match\": \"red\"}", "color", "other", "none");
            assertFound("attr.color, attr.color2", "{\"$match\": \"red blue\"}", "color");
            assertFound("title, attr.color2", "{\"$match\": {\"like\": \"%\"}}", "color", "other", "none");
            assertThat(ids("{\"filter\": {\"$not\": {\"attr.color\": {\"$match\": \"red\"}}}}", 0)).containsExactlyInAnyOrder("other", "names", "own", "none", "deep");
            assertThat(ids("{\"filter\": {\"$not\": {\"attr.color\": {\"$match\": {\"like\": \"%\"}}}}}", 0)).containsExactlyInAnyOrder("other", "names", "own", "none", "deep");

            assertThat(ids("{\"sort\": {\"attr.color2\": \"red blue\"}}", 10)).containsExactlyInAnyOrder("color", "other");
            assertThat(ids("{\"sort\": {\"$search\": {\"query\": \"red\", \"path\": {\"attr.color\": 5, \"attr.color2\": 1, \"title\": 0.1}}}}", 10)).containsExactly("color", "other", "none");
            assertThat(ids("{\"sort\": {\"$search\": {\"query\": \"blu\", \"path\": \"attr.color2\", \"prefix\": true}}}", 10)).containsExactly("color");
            assertThat(ids("{\"sort\": {\"$search\": {\"query\": \"shoos\", \"path\": \"attr.color\", \"fuzzy\": {\"maxEdits\": 1}}}}", 10)).containsExactly("color");
        });
    }

    @Test
    public void testExactEditsOfShortWords() throws Throwable
    {
        createTableWithIndex("{'text_paths': 'title, attr.*'}");
        createRows(Map.of("it", "{\"title\": \"it\", \"attr\": {\"a\": \"it\"}}", "at", "{\"title\": \"at\", \"attr\": {\"a\": \"at\"}}", "its", "{\"title\": \"its\"}",
                          "i", "{\"title\": \"i\", \"attr\": {\"a\": \"i\"}}", "shot", "{\"title\": \"shot\"}", "short", "{\"title\": \"shirts\"}"));
        String exact = "\"fuzzy\": {\"prefixLength\": 0, \"exactEdits\": true}";
        runThenFlushThenCompact(() -> {
            assertFound("title", "{\"$match\": {\"query\": \"it\", \"fuzzy\": {\"prefixLength\": 0}}}", "it");
            assertFound("title", "{\"$match\": {\"query\": \"it\", " + exact + "}}", "it", "at", "its");
            // not of the name of the member either
            assertFound("attr.a", "{\"$match\": {\"query\": \"it\", " + exact + "}}", "it", "at");
            assertFound("title", "{\"$match\": {\"query\": \"shirt\", \"fuzzy\": {}}}", "short");
            assertFound("title", "{\"$match\": {\"query\": \"shirt\", " + exact + "}}", "short", "shot");
            String search = select("{\"sort\": {\"$search\": {\"query\": \"it\", \"path\": \"title\", " + exact + "}}}", 10);
            List<Row> all = page(search, 100, null);
            assertThat(all).extracting(row -> row.id).containsExactlyInAnyOrder("it", "at", "its").startsWith("it");
            List<Row> paged = new ArrayList<>(page(search, 1, null));
            assertStateRefused(search.replace("\"exactEdits\": true", "\"exactEdits\": false"), lastState);
            page(search, 1, null);
            paged.addAll(page(search, 1, lastState));
            paged.addAll(page(search, 1, lastState));
            assertThat(paged).isEqualTo(all);
        });
        assertRefused("{\"filter\": {\"title\": {\"$match\": {\"query\": \"it\", \"fuzzy\": {\"exactEdits\": 1}}}}}", 0, "Not a boolean");
    }

    /**
     * One path has the texts of others, and another one the same text with its own analyzer.
     */
    @Test
    public void testCollectingPaths() throws Throwable
    {
        createTableWithIndex("{'text_paths': 'all, title, stems', 'sources.all': 'title, body, tags, price, ok, time, id, attr.*, all.words', 'sources.stems': 'title', 'index_analyzer.stems': 'english'}");
        createRows(Map.of("split", "{\"title\": \"Running red\", \"tags\": [\"wool\", \"shoe\"]}",
                          "whole", "{\"body\": \"a red shoe\", \"price\": 12.50, \"ok\": true}",
                          "values", "{\"price\": [1e3, -5], \"time\": {\"$date\": 1583064000000}, \"tags\": [{\"$objectId\": \"0123456789abcdef01234567\"}, {\"$binary\": \"QUJD\"}], \"id\": {\"$uuid\": \"cafe1234-0000-4000-8000-0000000000ab\"}}",
                          "members", "{\"attr\": {\"a\": \"shoe red\", \"b\": [7, \"green\"], \"c\": {\"d\": \"deep\"}}, \"other\": \"blue\"}",
                          "itself", "{\"all\": \"blue\", \"title\": null}",
                          "nested", "{\"all\": {\"words\": \"blue\"}, \"tags\": [[\"deep\"]]}"));
        runThenFlushThenCompact(() -> {
            assertFound("all", "{\"$match\": \"red shoe\"}", "split", "whole", "members");
            assertFound("all", "{\"$match\": \"running\"}", "split");
            assertFound("all", "{\"$match\": \"run\"}");
            assertFound("stems", "{\"$match\": \"run\"}", "split");
            assertFound("title", "{\"$match\": \"run\"}");
            assertFound("all", "{\"$phrase\": \"red shoe\"}", "whole");
            // not from one text into the next
            assertFound("all", "{\"$phrase\": \"red wool\"}");
            assertFound("all", "{\"$phrase\": {\"query\": \"wool shoe\", \"slop\": 5}}");

            // a number has the form that it is written in
            assertFound("all", "{\"$match\": \"12.50\"}", "whole");
            assertFound("all", "{\"$match\": \"12.5\"}");
            assertFound("all", "{\"$match\": \"1000\"}");
            assertFound("all", "{\"$match\": \"1e3\"}", "values");
            assertFound("all", "{\"$match\": \"true\"}", "whole");
            assertFound("all", "{\"$phrase\": \"2020-03-01T12:00:00Z\"}", "values");
            assertFound("all", "{\"$match\": \"cafe1234\"}", "values");
            assertFound("all", "{\"$match\": \"0123456789abcdef01234567\"}", "values");
            assertFound("all", "{\"$match\": \"QUJD\"}");
            assertFound("all", "{\"$match\": \"7 green\"}", "members");
            assertFound("all", "{\"$match\": \"deep\"}");
            assertFound("all", "{\"$match\": {\"like\": \"%\"}}", "split", "whole", "values", "members", "nested");

            // a member with the name of the path has its value, and its words aren't those of the path
            assertFound("all", "{\"$match\": \"blue\"}", "nested");
            assertFound("all", "\"blue\"", "itself");
            assertThat(ids("{\"filter\": {\"$not\": {\"all\": {\"$match\": \"red\"}}}}", 0)).containsExactlyInAnyOrder("values", "itself", "nested");
            assertThat(ids("{\"filter\": {\"$not\": {\"all\": {\"$phrase\": \"red shoe\"}}}}", 0)).containsExactlyInAnyOrder("split", "values", "members", "itself", "nested");
            // one text, which is the longest in the last row
            assertThat(ids("{\"sort\": {\"all\": \"red shoe\"}}", 10)).hasSize(3).endsWith("whole");
        });
    }

    @Test
    public void testCollectingPathBesideOtherMembers() throws Throwable
    {
        createTableWithIndex("{'text_paths': 'attr.*, attr.all', 'sources.attr.all': 'title'}");
        createRows(Map.of("row", "{\"attr\": {\"all\": \"blue\", \"x\": \"green\"}, \"title\": \"red\"}"));
        runThenFlushThenCompact(() -> {
            assertFound("attr.all", "{\"$match\": \"red\"}", "row");
            assertFound("attr.all", "{\"$match\": \"blue\"}");
            assertFound("attr.x", "{\"$match\": \"green\"}", "row");
        });
    }

    /**
     * Text paths, wildcard paths and collecting paths traverse arrays of objects at any depth without crossing element boundaries for phrases.
     */
    @Test
    public void testArraysOfObjects() throws Throwable
    {
        createTableWithIndex("{'text_paths': 'reviews.text, orders.items.note, attrs.*, attrs.own, all', " +
                             "'index_analyzer.attrs.own': 'whitespace', " +
                             "'sources.all': 'reviews.text, orders.items.*', " +
                             "'phrase_paths': 'reviews.text, orders.items.note, attrs.*, attrs.own, all'}");
        createRows(Map.of("one", "{\"reviews\": [{\"text\": \"nice red\"}], \"attrs\": [{\"k\": \"red\", \"own\": \"Running\"}], \"n\": 1}",
                          "many", "{\"reviews\": [null, \"plain\", 7, [{\"text\": \"hidden\"}], {\"text\": \"nice\"}, {\"text\": [\"soft\", \"blue\"]}], " +
                                  "\"orders\": [{\"items\": [{\"note\": \"fast ship\"}, {\"note\": \"box\"}]}], " +
                                  "\"attrs\": [{\"k\": \"red\", \"own\": \"Fast\"}, {\"k\": \"blue shoe\", \"own\": \"Light\"}], \"n\": 2}",
                          "long", "{\"reviews\": [{\"text\": \"nice extra words\"}, {\"text\": \"more words here\"}], " +
                                  "\"orders\": [{\"items\": [{\"note\": \"fast\"}]}, {\"items\": [{\"note\": \"ship\"}]}], \"n\": 3}",
                          "empty", "{\"reviews\": [], \"orders\": [{\"items\": []}], \"attrs\": [null, \"str\", [{\"k\": \"red\"}]], \"n\": 4}",
                          "none", "{\"reviews\": [null, {\"other\": \"nice\"}], \"n\": 5}",
                          "gone", "{\"reviews\": [{\"text\": \"nice gone\"}], \"n\": 6}"));

        assertArraysOfObjectsInitial();
        flush();
        assertArraysOfObjectsInitial();

        // replace a document in a second sstable and delete another
        execute("INSERT INTO %s (id, doc) VALUES ('one', '{\"reviews\": [{\"text\": \"updated green\"}], \"attrs\": [{\"k\": \"green\"}], \"n\": 1}')");
        execute("DELETE FROM %s WHERE id = 'gone'");
        runThenFlushThenCompact(() -> {
            assertFound("reviews.text", "{\"$match\": \"updated\"}", "one");
            assertFound("reviews.text", "{\"$match\": \"gone\"}");
            assertFound("reviews.text", "{\"$match\": \"nice\"}", "many", "long");
            assertFound("reviews.text", "{\"$match\": {\"query\": \"nice soft\", \"matchCriteria\": \"all\"}}", "many");
            assertFound("reviews.text", "{\"$match\": {\"query\": \"nice updated\", \"matchCriteria\": \"any\"}}", "one", "many", "long");
            assertFound("reviews.text", "{\"$match\": {\"query\": \"upd\", \"prefix\": true}}", "one");
            assertFound("reviews.text", "{\"$phrase\": \"updated green\"}", "one");
            assertFound("reviews.text", "{\"$phrase\": \"nice soft\"}");
            assertThat(ids("{\"filter\": {\"$not\": {\"reviews.text\": {\"$match\": \"nice\"}}}}", 0))
            .containsExactlyInAnyOrder("one", "empty", "none");
            assertThat(ids("{\"sort\": {\"$search\": {\"query\": \"nice\", \"path\": \"reviews.text\"}}}", 10))
            .containsExactly("many", "long");
            assertFound("attrs.k", "{\"$match\": \"green\"}", "one");
            assertFound("attrs.k", "{\"$match\": \"red blue\"}", "many");
            assertFound("all", "{\"$match\": \"updated\"}", "one");
            assertFound("all", "{\"$match\": \"nice box\"}", "many");
            assertFound("all", "{\"$phrase\": \"fast ship\"}", "many");
        });
    }

    private void assertArraysOfObjectsInitial()
    {
        assertFound("reviews.text", "{\"$match\": \"nice\"}", "one", "many", "long", "gone");
        assertFound("reviews.text", "{\"$match\": {\"query\": \"nice blue\", \"matchCriteria\": \"all\"}}", "many");
        assertFound("reviews.text", "{\"$match\": {\"query\": \"red blue\", \"matchCriteria\": \"any\"}}", "one", "many");
        assertFound("reviews.text", "{\"$match\": {\"query\": \"so\", \"prefix\": true}}", "many");
        assertFound("reviews.text", "{\"$match\": \"hidden\"}");
        assertFound("reviews.text", "{\"$match\": \"plain\"}");
        assertFound("reviews.text", "{\"$phrase\": \"nice red\"}", "one");
        assertFound("reviews.text", "{\"$phrase\": \"nice soft\"}");
        assertFound("reviews.text", "{\"$phrase\": \"soft blue\"}");
        assertThat(ids("{\"filter\": {\"$not\": {\"reviews.text\": {\"$match\": \"nice\"}}}}", 0))
        .containsExactlyInAnyOrder("empty", "none");

        // ranking order by total word length across elements: one (2), gone (2), many (3), long (6)
        List<String> ranked = ids("{\"sort\": {\"$search\": {\"query\": \"nice\", \"path\": \"reviews.text\"}}}", 10);
        assertThat(ranked).hasSize(4);
        assertThat(ranked.subList(0, 2)).containsExactlyInAnyOrder("one", "gone");
        assertThat(ranked.subList(2, 4)).containsExactly("many", "long");

        // two-level arrays of objects
        assertFound("orders.items.note", "{\"$match\": \"fast ship\"}", "many", "long");
        assertFound("orders.items.note", "{\"$phrase\": \"fast ship\"}", "many");
        assertFound("orders.items.note", "{\"$phrase\": \"ship box\"}");

        // wildcard path below an array of objects, with an explicit sibling path using its own analyzer
        assertFound("attrs.k", "{\"$match\": \"red\"}", "one", "many");
        assertFound("attrs.k", "{\"$match\": \"red blue\"}", "many");
        assertFound("attrs.own", "{\"$match\": \"Running\"}", "one");
        assertFound("attrs.own", "{\"$match\": \"running\"}");
        assertFound("attrs.own", "{\"$match\": \"Fast Light\"}", "many");
        assertFound("attrs.own", "{\"$phrase\": \"Fast Light\"}");
        assertFound("attrs.k", "{\"$phrase\": \"blue shoe\"}", "many");
        assertFound("attrs.k", "{\"$phrase\": \"red blue\"}");
        assertThat(ids("{\"filter\": {\"$not\": {\"attrs.k\": {\"$match\": \"red\"}}}}", 0))
        .containsExactlyInAnyOrder("long", "empty", "none", "gone");
        assertThat(ids("{\"sort\": {\"$search\": {\"query\": \"red\", \"path\": \"attrs.k\"}}}", 10))
        .containsExactly("one", "many");

        // collecting path through arrays of objects
        assertFound("all", "{\"$match\": \"nice box\"}", "many");
        assertFound("all", "{\"$phrase\": \"fast ship\"}", "many");
        assertFound("all", "{\"$phrase\": \"nice fast\"}");
        assertFound("all", "{\"$match\": \"hidden\"}");
    }

    /**
     * The options name all elements of an array by the path without a position.
     */
    @Test
    public void testPositionsInOptionsAreRefused()
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        for (String step : List.of("2", "&2", "&*", "&=2"))
        {
            for (String option : List.of("pattern_paths", "text_paths", "phrase_paths"))
                assertOptionsRefused((option.equals("text_paths") ? "{'" : "{'text_paths': 'a', '") + option + "': 'a." + step + "'}", "A path in " + option + " can't have the segment '" + step + '\'');
            assertOptionsRefused("{'text_paths': 'a', 'sources.a': 'b." + step + "'}", "A path in sources.a can't have the segment '" + step + '\'');
        }
    }

    @Test
    public void testSourcesThatAreRefused()
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        assertOptionsRefused("{'text_paths': 'title', 'sources.all': 'title'}", "The path of sources.all must be in text_paths");
        assertOptionsRefused("{'text_paths': 'all', 'sources': 'title'}", "sources");
        assertOptionsRefused("{'text_paths': 'all', 'sources.all': ''}", "Empty or repeated path in sources.all");
        assertOptionsRefused("{'text_paths': 'all', 'sources.all': 'title, title'}", "Empty or repeated path in sources.all");
        assertOptionsRefused("{'text_paths': 'all', 'sources.all': '*'}", "can't have a wildcard");
        assertOptionsRefused("{'text_paths': 'all', 'sources.all': 'all'}", "has sources itself: 'all'");
        assertOptionsRefused("{'text_paths': 'all, more', 'sources.all': 'title, more', 'sources.more': 'body'}", "has sources itself: 'more'");
        assertOptionsRefused("{'text_paths': 'all', 'sources.all': 'attr.*, title, attr.color'}", "The wildcard 'attr.*' in sources.all can't stand for 'attr.color', which is there by itself");
        assertOptionsRefused("{'text_paths': 'attr.all', 'sources.attr.all': 'attr.*'}", "The wildcard 'attr.*' in sources.attr.all can't stand for 'attr.all', which has sources");
        assertOptionsRefused("{'text_paths': 'all.*', 'sources.all.*': 'title'}", "can't have sources");
        assertOptionsRefused("{'text_paths': 'all', 'sources.all': 'title', 'typing_paths': 'all'}", "can't be in typing_paths: 'all'");
    }

    @Test
    public void testLongestWordsOfMembers() throws Throwable
    {
        createTableWithIndex("{'text_paths': 'a.*', 'index_analyzer': '{\"tokenizer\": {\"name\": \"whitespace\", \"args\": {\"maxTokenLen\": \"2000\"}}}'}");
        String name = "n".repeat(100);
        String longest = "x".repeat(1024 - 101);
        String longName = "\u6F22".repeat(400);
        createRows(Map.of("fits", "{\"a\": {\"" + name + "\": \"" + longest + "\"}}", "long", "{\"a\": {\"" + name + "\": \"" + longest + "x\"}}",
                          "name", "{\"a\": {\"" + longName + "\": \"x\"}}"));
        runThenFlushThenCompact(() -> {
            assertFound("a." + name, "{\"$match\": \"" + longest + "\"}", "fits");
            assertFound("a." + name, "{\"$match\": {\"like\": \"xx%\"}}", "fits");
            assertFound("a." + name, "{\"$match\": {\"like\": \"%\"}}", "fits");
            assertFound("a." + longName, "{\"$match\": {\"like\": \"%\"}}");
            assertFound("a." + name, "{\"$match\": {\"regex\": \"x*\"}}", "fits");
            for (String operand : new String[]{ "{\"query\": \"shoes\", \"fuzzy\": {}}", "{\"like\": \"%x\"}", "{\"regex\": \"x*\"}" })
                assertRefused("{\"filter\": {\"a." + "n".repeat(990) + "\": {\"$match\": " + operand + "}}}", 0, "The name of the member is too long");
            assertRefused("{\"filter\": {\"a." + name + "\": {\"$match\": \"" + longest + "x\"}}}", 0, "more than 1024 bytes");
        });
    }

    @Test
    public void testMostWordsWithDifferentAnalyzers()
    {
        createTableWithIndex(MIXED_ANALYZERS);
        createRows(Map.of("a", "{\"title\": \"run\"}", "b", "{\"body\": \"run\"}"));
        String match = "{\"filter\": {\"title, body, tags\": {\"$match\": \"" + "running ".repeat(512);
        assertThat(ids(match + "\"}}}", 0)).containsExactly("a");
        assertRefused(match + "shoes\"}}}", 0, "more than 512 words");
    }

    @Test
    public void testSearchWithDifferentAnalyzers() throws Throwable
    {
        createTableWithIndex(MIXED_ANALYZERS);
        createRows(Map.of("all", "{\"title\": \"run\", \"body\": \"running\", \"tags\": \"running\"}",
                          "body", "{\"title\": \"walk\", \"body\": \"running\", \"tags\": \"walking\"}",
                          "tags", "{\"title\": \"walk\", \"body\": \"walking\", \"tags\": \"running\"}",
                          "none", "{\"title\": \"walk\", \"body\": \"run\", \"tags\": \"run\"}"));

        String search = "{\"sort\": {\"$search\": {\"query\": \"running\", \"path\": {\"title\": 10, ";
        runThenFlushThenCompact(() -> {
            assertThat(ids(search + "\"body\": 2, \"tags\": 1}}}}", 10)).containsExactly("all", "body", "tags");
            assertThat(ids(search + "\"body\": 1, \"tags\": 2}}}}", 10)).containsExactly("all", "tags", "body");
        });
    }

    @Test
    public void testSearchesThatAreRefused() throws Throwable
    {
        createProducts();
        String query = "{\"query\":{\"match\":{\"title\":\"red\"}}}";
        assertThat(executeNet(select(query, 1000)).all()).hasSize(2);
        assertInvalidMessageNet("LIMIT", select(query, 0));
        assertInvalidMessageNet("LIMIT", select(query, 1001));
        assertInvalidMessageNet("aggregate", select(query, 0));
        String count = select(query, 10).replace("id, doc, note", "count(*)");
        assertThat(executeNet(count).one().getLong(0)).isEqualTo(2);
        // of all rows that the search finds, whatever the LIMIT is
        assertThat(executeNet(count.replace("count(*)", "max(id)").replace("LIMIT 10", "LIMIT 1")).one().getString(0)).isEqualTo("P3");
        String search = "\"$search\": {\"query\": \"red\", \"path\": \"title\"}";
        assertRefused("{\"sort\": {" + search + ", \"price\": 1}}", 10, "text score cannot have other fields");
        for (String value : new String[]{ "{\"sku\": \"red\"}", "{\"$search\": {\"query\": \"red\", \"path\": [\"title\", \"sku\"]}}" })
            assertRefused("{\"sort\": " + value + '}', 10, "sku");
        assertRefused("{\"filter\": {\"title, sku\": {\"$match\": \"red\"}}}", 10, "sku");
    }

    private void assertRefused(String expression, int limit, String message)
    {
        assertThatThrownBy(() -> executeSearch(select(expression, limit))).as(expression).isInstanceOf(InvalidRequestException.class).hasMessageContaining(message);
    }

    /**
     * The words that can stand for those of a search, times the paths, are at most 8,000. A filter has no such limit.
     */
    @Test
    public void testMoreWordsAndPathsThanASearchCanHave()
    {
        List<String> paths = new ArrayList<>();
        for (int i = 0; i < 16; i++)
            paths.add("p" + i);
        createTableWithIndex("{'text_paths': '" + String.join(", ", paths) + "'}");
        execute("INSERT INTO %s (id, doc) VALUES ('found', '{\"p1\": \"zorbex\"}')");
        String search = "{\"sort\": {\"$search\": {\"query\": \"%s\", \"path\": [%s], %s}}}";
        String eight = '"' + String.join("\", \"", paths.subList(0, 8)) + '"';
        String nine = '"' + String.join("\", \"", paths.subList(0, 9)) + '"';
        String all = '"' + String.join("\", \"", paths) + '"';
        assertThat(ids(String.format(search, "zorb", eight, "\"prefix\": true, \"maxExpansions\": 1000"), 10)).containsExactly("found");
        assertThat(ids(String.format(search, "zorb", all, "\"prefix\": true"), 10)).containsExactly("found");
        assertThat(ids(String.format(search, "zorbez ".repeat(10), all, "\"fuzzy\": {}"), 10)).containsExactly("found");
        assertThat(ids(String.format(search, "zorbez ".repeat(60), all, "\"fuzzy\": {}"), 10)).containsExactly("found");
        for (String refused : new String[]{ String.format(search, "zorb", nine, "\"prefix\": true, \"maxExpansions\": 1000"),
                                            String.format(search, "zorbez ".repeat(11), all, "\"fuzzy\": {}, \"maxExpansions\": 50") })
            assertThatThrownBy(() -> ids(refused, 10)).isInstanceOf(InvalidRequestException.class).hasMessageContaining("more than 8000");
        assertThat(ids("{\"filter\": {\"" + String.join(", ", paths) + "\": {\"$match\": {\"query\": \"" + "zorbez ".repeat(11) + "\", \"fuzzy\": {}}}}}", 10)).containsExactly("found");
    }

    @Test
    public void testAnalyzersOfPaths() throws Throwable
    {
        createTableWithIndex("{'text_paths': 'title, tags, body', 'index_analyzer': 'english', 'query_analyzer': 'standard', " +
                             "'index_analyzer.tags': 'whitespace', 'query_analyzer.body': 'english'}");
        createRows(Map.of("a", "{\"title\": \"running\", \"tags\": \"running\", \"body\": \"running\"}",
                          "b", "{\"title\": \"run\", \"tags\": \"run\", \"body\": \"run\"}"));

        runThenFlushThenCompact(() -> {
            assertThat(ids("{\"filter\": {\"title\": {\"$match\": \"run\"}}}", 0)).containsExactlyInAnyOrder("a", "b");
            assertThat(ids("{\"filter\": {\"title\": {\"$match\": \"running\"}}}", 0)).isEmpty();
            assertThat(ids("{\"filter\": {\"tags\": {\"$match\": \"run\"}}}", 0)).containsExactly("b");
            assertThat(ids("{\"filter\": {\"tags\": {\"$match\": \"running\"}}}", 0)).containsExactly("a");
            assertThat(ids("{\"filter\": {\"tags\": {\"$match\": \"RUNNING\"}}}", 0)).isEmpty();
            assertThat(ids("{\"filter\": {\"body\": {\"$match\": \"running\"}}}", 0)).containsExactlyInAnyOrder("a", "b");
        });
    }

    @Test
    public void testAnalyzersOfPathsThatAreRefused()
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        for (String option : List.of("index_analyzer", "query_analyzer"))
        {
            String options = "{'text_paths': 'title', 'index_analyzer': 'english', '" + option + '.';
            assertOptionsRefused(options + "tags': 'standard'}", "The path of " + option + ".tags must be in text_paths");
            assertOptionsRefused(options + "title': 'standard', '" + option + ". title': 'english'}", "Repeated path in the options " + option + ": 'title'");
            assertOptionsRefused(options + "title': 'no such'}", "Invalid analyzer config");
        }
        assertOptionsRefused("{'text_paths': 'title, tags', 'index_analyzer.title': 'english', 'query_analyzer.tags': 'standard'}",
                             "Cannot specify query_analyzer.tags without index_analyzer or index_analyzer.tags");
    }

    @Test
    public void testWholeValuesOfATextPath() throws Throwable
    {
        createTableWithIndex("{'text_paths': 'title', 'index_analyzer.title': 'english', 'query_analyzer.title': 'whitespace'}");
        String start = "x".repeat(127) + ' ';
        createRows(Map.of("first", "{\"title\": \"running\"}",
                          "second", "{\"title\": \"" + start + "left\"}",
                          "third", "{\"title\": \"" + start + "right\"}"));

        runThenFlushThenCompact(() -> {
            assertThat(ids("{\"filter\": {\"title\": {\"$match\": \"run\"}}}", 0)).containsExactly("first");
            assertThat(ids("{\"filter\": {\"title\": \"run\"}}", 0)).isEmpty();
            assertThat(ids("{\"filter\": {\"title\": \"" + start + "right\"}}", 0)).containsExactly("third");
            assertThat(ids("{\"filter\": {\"title\": {\"$in\": [\"running\", \"" + start + "left\"]}}}", 0)).containsExactlyInAnyOrder("first", "second");
            assertThat(ids("{\"sort\": {\"title\": 1}}", 0)).containsExactly("first", "second", "third");
            assertThat(ids("{\"sort\": {\"title\": -1}}", 0)).containsExactly("third", "second", "first");
        });
    }

    @Test
    public void testOptionsThatAreRefused()
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        for (String options : new String[]{ "{'text_paths': 'a, a'}", "{'text_paths': 'a,,b'}", "{'text_paths': '_id'}", "{'text_paths': '$vector'}",
                                            "{'text_paths': 'a', 'index_analyzer': 'no such'}", "{'index_analyzer': 'english'}",
                                            "{'text_paths': 'a', 'query_analyzer': 'english'}", "{'text_path': 'a'}",
                                            "{'text_paths': 'a', 'typing_paths': 'b'}", "{'typing_paths': 'a'}" })
        {
            assertThatThrownBy(() -> createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = " + options))
            .as(options).isInstanceOf(RuntimeException.class);
        }
        createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() +
                    "' WITH OPTIONS = {'text_paths': 'a.b', 'index_analyzer': 'english', 'query_analyzer': 'standard'}");
    }

    private void assertOptionsRefused(String options, String message)
    {
        assertThatThrownBy(() -> createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = " + options))
        .as(options).hasMessageContaining(message);
    }

    private static String pathsOption(String name, int count)
    {
        return '\'' + name + "': '" + IntStream.range(0, count).mapToObj(i -> "p" + i).collect(Collectors.joining(", ")) + '\'';
    }

    /**
     * Each text field takes room in every segment and memtable. With an analyzer other than the default one a path for typing
     * has two.
     */
    @Test
    public void testMostTextFields()
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        assertOptionsRefused('{' + pathsOption("text_paths", 65) + '}', "at most 64");
        String english = ", 'index_analyzer': 'english', ";
        assertOptionsRefused('{' + pathsOption("text_paths", 33) + english + pathsOption("typing_paths", 33) + '}', "at most 64");
        assertOptionsRefused('{' + pathsOption("text_paths", 64) + english + pathsOption("typing_paths", 1) + '}', "at most 64");

        for (String options : new String[]{ pathsOption("text_paths", 64), pathsOption("text_paths", 32) + english + pathsOption("typing_paths", 32) })
        {
            createTableWithIndex('{' + options + '}');
            execute("INSERT INTO %s (id, doc) VALUES ('k', '{\"p31\": \"running shoes\"}')");
            flush();
            assertThat(ids("{\"sort\": {\"$search\": {\"query\": \"runn\", \"path\": \"p31\", \"prefix\": true}}}", 10)).containsExactly("k");
        }
    }

    /**
     * A path has no wildcards.
     */
    @Test
    public void testAsteriskInAPath()
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        for (String options : new String[]{ "{'text_paths': '*'}", "{'text_paths': 'a.*.*'}", "{'text_paths': 'a.*.b, c'}", "{'pattern_paths': 'a.*'}",
                                            "{'pattern_paths': '*.a'}" })
            assertOptionsRefused(options, "wildcard");
        createProducts();
        for (String expression : new String[]{ "{\"sort\": {\"$search\": {\"query\": \"red\", \"path\": \"*\"}}}", "{\"sort\": {\"$search\": {\"query\": \"red\", \"path\": {\"title.*\": 2}}}}",
                                               "{\"filter\": {\"title, *\": {\"$match\": \"red\"}}}" })
            assertThatThrownBy(() -> ids(expression, 10)).as(expression).isInstanceOf(InvalidRequestException.class).hasMessageContaining("wildcard");
        assertOptionsRefused("{'text_paths': 'a', 'typing_paths': 'a.*'}", "must be in");
        assertOptionsRefused("{'text_paths': 'a', 'phrase_paths': 'a, b'}", "must be in");
        assertOptionsRefused("{'phrase_paths': 'a'}", "must be in");
        assertOptionsRefused("{'text_paths': 'a', 'phrase_paths': 'a, a'}", "repeated path");
        // a part of a name
        createTableWithIndex("{'text_paths': 'a*'}");
        execute("INSERT INTO %s (id, doc) VALUES ('k', '{\"a*\": \"red\"}')");
        assertThat(ids("{\"sort\": {\"a*\": \"red\"}}", 10)).containsExactly("k");
    }

    @Test
    public void testPagingStates()
    {
        createProducts();
        String search = "{\"query\":{\"multi_match\":{\"query\":\"red shoes\",\"fields\":[\"title\",\"brand\"],\"type\":\"best_fields_per_word\"}}}";
        String query = select(search, 10);
        byte[] state = clientPage(query, null);
        assertThat(state).isNotNull();
        clientPage(query, state);
        for (String other : new String[]{ search.replace("red shoes", "red shoe"), "{\"sort\":{\"price\":1}}" })
        {
            byte[] ofOther = clientPage(select(other, 10), null);
            assertClientStateRefused(query, ofOther);
            assertClientStateRefused(select(other, 10), state);
        }
        for (int i = 0; i < state.length; i++)
        {
            byte[] changed = state.clone();
            changed[i] ^= 1;
            // the last two are what remains of the limit, which isn't more than that of the query
            if (i < state.length - 2)
                assertClientStateRefused(query, changed);
        }
        assertClientStateRefused(query, Arrays.copyOf(state, state.length / 2));
    }

    private byte[] clientPage(String query, byte[] state)
    {
        ResultSet page = executeNet(new SimpleStatement(formatQuery(query)).setFetchSize(1).setPagingStateUnsafe(state));
        assertThat(page.getAvailableWithoutFetching()).isEqualTo(1);
        return page.getExecutionInfo().getPagingStateUnsafe();
    }

    private void assertClientStateRefused(String query, byte[] state)
    {
        assertThatThrownBy(() -> clientPage(query, state)).isInstanceOfAny(InvalidQueryException.class, ProtocolError.class).hasMessageContaining("paging state");
    }

    private void assertStateRefused(String query, byte[] state)
    {
        assertThatThrownBy(() -> page(query, 1, state)).isInstanceOfAny(InvalidRequestException.class, ProtocolException.class).hasMessageContaining("paging state");
    }

    /**
     * Weights of another search in a paging state are refused.
     */
    @Test
    public void testWeightsOfAnotherSearch() throws Exception
    {
        createProducts();
        AbstractJsonIndex json = (AbstractJsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index);
        String expression = "{\"sort\": {\"$search\": {\"query\": \"red shoes\", \"path\": \"title\"}}}";
        JsonExpression search = json.customExpressionFor(currentTableMetadata(), ByteBufferUtil.bytes(expression));
        for (String other : new String[]{ expression.replace("title", "brand"), expression.replace("red", ""), expression.replace("\"path\"", "\"matchCriteria\": \"all\", \"path\"") })
        {
            TextQuery query = json.customExpressionFor(currentTableMetadata(), ByteBufferUtil.bytes(other)).query().sort().search();
            RankedText weights = RankedText.of(query, json.statistics(query, null, null, steps -> {}), true);
            assertThatThrownBy(() -> search.withRankedText(weights)).as(other).isInstanceOf(InvalidRequestException.class);
        }

        // larger than any that the path has here
        String light = "{\"sort\": {\"$search\": {\"query\": \"nowhere\", \"path\": {\"title\": 0.01}}}}";
        TextQuery heavy = json.customExpressionFor(currentTableMetadata(), ByteBufferUtil.bytes(light.replace("0.01", "100"))).query().sort().search();
        RankedText weights = RankedText.of(heavy, json.statistics(heavy, null, null, steps -> {}), true);
        assertThatThrownBy(() -> json.customExpressionFor(currentTableMetadata(), ByteBufferUtil.bytes(light)).withRankedText(weights))
        .isInstanceOf(InvalidRequestException.class);
    }

    /**
     * Other rows are written between the pages: no row twice, none missing, and the scores never rise.
     */
    @Test
    public void testPagesWhileOtherRowsAreWritten()
    {
        createTableWithIndex(RandomTextTable.INDEX_OPTIONS);
        JsonTableModel table = new JsonTableModel();
        for (int i = 0; i < 1500; i++)
            write(table, Write.insert("p" + i, "{\"title\": \"red" + " shoe".repeat(i % 7) + " x".repeat(i % 11) + "\"}", null, 10));
        TextModel.Search search = new TextModel.Search("red shoe", Map.of("title", 1.0), false, 0, 0, false);
        TextModel model = new TextModel(search, counts(search));
        String query = select("{\"sort\": " + search.sort() + '}', 200);
        List<Row> rows = new ArrayList<>();
        byte[] state = null;
        do
        {
            rows.addAll(page(query, 48, state));
            state = lastState;
            for (int i = 0; i < 20; i++)
                execute("INSERT INTO %s (id, doc) VALUES (?, '{\"title\": \"blue shirt\"}')", "other" + rows.size() + '-' + i);
        }
        while (state != null);
        assertThat(rows).hasSize(200);
        model.assertPage("all pages", table.rows(), null, 200, rows);
    }

    /** As the index has them, with the documents that were replaced as long as they are in it. */
    private TextModel.Counts counts(TextModel.Search search)
    {
        return TextModel.Counts.of(search, (AbstractJsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index), currentTableMetadata());
    }

    /**
     * The words of other rows don't push out those of the few that a filter lets through.
     */
    @Test
    public void testFewRowsWithRareWords()
    {
        createTenants();
        String search = "{\"filter\": {\"tenant\": \"%s\"}, \"sort\": {\"$search\": {\"query\": \"shoe\", \"path\": \"title\", \"prefix\": true, \"maxExpansions\": 50}}}";
        for (int i = 0; i < 3; i++)
        {
            // on two pages
            assertThat(ids(String.format(search, "small"), 10)).containsExactly("small0", "small1", "small2", "small3");
            assertThat(lastWarnings).isEmpty();
            assertThat(ids(String.format(search, "big"), 200)).hasSize(150);
            assertThat(ids(String.format(search, "nobody"), 200)).isEmpty();
            if (i == 0)
                flush();
            else
                compact();
        }
    }

    /**
     * A replica can look for all words that match, or read the rows of the filter. The rows, their order and the scores, which
     * the paging states have, are the same.
     */
    @Test
    public void testListsAndRowsOfAFilter()
    {
        checkListsAndRowsOfAFilter();
    }

    /**
     * A row with a word of its own is found beside more frequent ones of others than stand for the start of a word.
     */
    @Test
    public void testWordOfItsOwn()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        for (int i = 0; i < 480; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "big" + i, "{\"tenant\": \"big\", \"title\": \"zor" + (char) ('a' + i / 2 % 24) + (char) ('a' + i / 48) + "\"}");
        for (int i = 0; i < 999; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, '{\"tenant\": \"small\", \"title\": \"other\"}')", "small" + i);
        execute("INSERT INTO %s (id, doc) VALUES ('own', '{\"tenant\": \"small\", \"title\": \"zorzz\"}')");
        String search = select("{\"filter\": {\"tenant\": \"small\"}, \"sort\": {\"$search\": {\"query\": \"zor\", \"path\": \"title\", \"prefix\": true}}}", 10);
        assertThat(page(search, 100, null)).extracting(row -> row.id).containsExactly("own");
        assertThat(lastWarnings).isEmpty();

        execute("INSERT INTO %s (id, doc) VALUES ('one more', '{\"tenant\": \"small\"}')");
        long before = JsonSearchMetrics.bestWordsOfPrefix.getCount();
        assertThat(page(search, 100, null)).extracting(row -> row.id).containsExactly("own");
        assertThat(lastWarnings).isEmpty();
        assertThat(JsonSearchMetrics.bestWordsOfPrefix.getCount()).isEqualTo(before);
        assertThat(page(search.replace("\"prefix\": true", "\"prefix\": true, \"maxExpansions\": 200"), 100, null)).extracting(row -> row.id).containsExactly("own");
        assertThat(lastWarnings).isEmpty();
        assertThat(JsonSearchMetrics.bestWordsOfPrefix.getCount()).isEqualTo(before + 1);

        // as many as match
        assertThat(page(search.replace("\"prefix\": true", "\"prefix\": true, \"maxExpansions\": 1000"), 100, null)).extracting(row -> row.id).containsExactly("own");
        before = JsonSearchMetrics.bestWordsOfFuzzy.getCount();
        page(search.replace("\"query\": \"zor\"", "\"query\": \"zoraa\"").replace("\"prefix\": true", "\"fuzzy\": {}, \"maxExpansions\": 3"), 100, null);
        assertThat(lastWarnings).isEmpty();
        assertThat(JsonSearchMetrics.bestWordsOfFuzzy.getCount()).isEqualTo(before + 1);
    }

    /**
     * A filter, a ranked search and a count find the rows that have so many of the words. Stop words aren't among these, and one that is typed twice counts twice.
     */
    @Test
    public void testSomeOfTheWords()
    {
        createTableWithIndex("{'text_paths': 'title, body', 'index_analyzer.title': 'english'}");
        Random random = new Random(3);
        String[] words = { "abak", "abap", "ubak", "zorbak", "zorbap", "zorbuk", "zorbakum", "kim", "kom", "kum" };
        Map<String, Row> rows = new TreeMap<>();
        for (int place = 0; place < 3; place++)
        {
            for (int i = 0; i < 150; i++)
            {
                String id = "k" + random.nextInt(350);
                String doc = "{\"title\": \"" + someOf(random, words, 4) + " the\", \"body\": \"" + someOf(random, words, 3) + "\"}";
                execute("INSERT INTO %s (id, doc) VALUES (?, ?)", id, doc);
                rows.put(id, new Row(id, doc, null));
            }
            if (place < 2)
                flush();
            for (int i = 0; i < 60; i++)
            {
                String text = someOf(random, words, 6);
                if (text.isEmpty())
                    continue;
                if (random.nextInt(3) == 0)
                    text += ' ' + text.split(" ")[0];
                Map<String, Double> paths = random.nextBoolean() ? Map.of("title", 1.0) : Map.of("title", 3.0, "body", 0.5);
                int maxEdits = random.nextInt(3);
                boolean hasPrefix = random.nextInt(3) == 0;
                String minimum = random.nextBoolean() ? Integer.toString(1 + random.nextInt(6)) : 10 * random.nextInt(11) + "%";
                TextModel.Search wanted = new TextModel.Search(text, paths, false, maxEdits, 1, hasPrefix).withMinimum(minimum);
                TextModel.Search asked = new TextModel.Search("the " + text.replace(" ", " of "), paths, false, maxEdits, 1, hasPrefix).withMinimum(minimum);
                Set<String> expected = rows.values().stream().filter(wanted::matches).map(row -> row.id).collect(Collectors.toSet());
                String filter = "{\"filter\": " + asked.match() + '}';
                assertThat(all(select(filter, 0))).as(filter).isEqualTo(expected);
                String ranked = "{\"sort\": " + asked.sort() + '}';
                assertThat(all(select(ranked, 1000))).as(ranked).isEqualTo(expected);
                long count = executeSearch(select(filter, 0).replace("id, doc, note", "count(*)")).one().getLong("count");
                assertThat(count).as(filter).isEqualTo(expected.size());
            }
        }
    }

    /**
     * After the rows with the best words for what is typed, those that have so many words only with another one.
     */
    @Test
    public void testOtherWordsBesideANumberOfWords()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        createRows(Map.of("both", "{\"title\": \"red shoe\"}", "shoe", "{\"title\": \"shoe\"}", "shoe2", "{\"title\": \"shoe\"}",
                          "without", "{\"title\": \"red blue\"}", "other", "{\"title\": \"red shovel\"}", "one", "{\"title\": \"shovel\"}"));
        String query = select("{\"sort\": {\"$search\": {\"query\": \"red blue sho\", \"path\": \"title\", \"prefix\": true, \"maxExpansions\": 1, \"minimumShouldMatch\": 2}}}", 10);
        for (int i = 0; i < 2; i++)
        {
            assertThat(all(query)).containsExactly("both", "other", "without");
            assertThat(page(query, 10, null)).extracting(row -> row.id).endsWith("other");
            flush();
        }
    }

    private static String someOf(Random random, String[] words, int most)
    {
        return IntStream.range(0, random.nextInt(most + 1)).mapToObj(i -> words[random.nextInt(words.length)]).collect(Collectors.joining(" "));
    }

    private Set<String> all(String query)
    {
        List<String> ids = new ArrayList<>();
        byte[] state = null;
        do
        {
            page(query, 37, state).forEach(row -> ids.add(row.id));
            state = lastState;
        }
        while (state != null);
        assertThat(ids).as(query).doesNotHaveDuplicates();
        return new TreeSet<>(ids);
    }

    /**
     * A search that doesn't go through all words of the index finds all rows of a narrow filter. Without one it has the best
     * words that it has seen for the start of a word, with a warning, and fails for fuzzy words.
     */
    @Test
    public void testMoreWordsThanASearchLooksAt()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        for (int i = 0; i < 10; i++)
        {
            // of all beginnings, so that a walk can't leave out many of them
            StringBuilder title = new StringBuilder();
            for (int j = 0; j < 1000; j++)
            {
                int start = 45 * (1000 * i + j);
                title.append((char) ('a' + start / 17576)).append((char) ('a' + start / 676 % 26)).append((char) ('a' + start / 26 % 26))
                     .append((char) ('a' + start % 26)).append("qqqq ");
            }
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "big" + i, "{\"tenant\": \"big\", \"title\": \"" + title + "\"}");
        }
        execute("INSERT INTO %s (id, doc) VALUES ('near', '{\"tenant\": \"small\", \"title\": \"zorbez\"}')");
        execute("INSERT INTO %s (id, doc) VALUES ('exact', '{\"tenant\": \"small\", \"title\": \"zorbex\"}')");
        String sort = "\"sort\": {\"$search\": {\"query\": \"zorbex\", \"path\": \"title\", \"fuzzy\": {\"prefixLength\": 0}}}}";
        String narrow = select("{\"filter\": {\"tenant\": \"small\"}, " + sort, 10);
        String wide = select('{' + sort, 10);
        // which of the many other words that begin so a search sees depends on the parts of the index
        execute("INSERT INTO %s (id, doc) VALUES ('start', '{\"title\": \"zz\"}')");
        for (int i = 0; i < 30; i++)
        {
            StringBuilder title = new StringBuilder();
            for (int j = 0; j < 100; j++)
                title.append("zza").append((char) ('a' + i % 26)).append((char) ('a' + i / 26)).append((char) ('a' + j / 26)).append((char) ('a' + j % 26)).append("qq ");
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "long" + i, "{\"title\": \"" + title + "\"}");
        }
        String prefix = select("{\"sort\": {\"$search\": {\"query\": \"zz\", \"path\": \"title\", \"prefix\": true, \"maxExpansions\": 50}}}", 10);
        assertThat(page(wide, 100, null)).extracting(row -> row.id).containsExactly("exact", "near");
        assertThat(lastWarnings).isEmpty();
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 1_000_000))
        {
            for (int i = 0; i < 2; i++)
            {
                assertThat(page(narrow, 100, null)).extracting(row -> row.id).containsExactly("exact", "near");
                assertThat(lastWarnings).isEmpty();
                // the nearest words can be after those that were looked at
                long refused = JsonSearchMetrics.endedByLimit.getCount();
                assertThatThrownBy(() -> page(wide, 100, null)).isInstanceOf(InvalidRequestException.class).hasMessageContaining("is too expensive.")
                                                               .hasMessageContaining("The words near to 'zorbex' at 'title' may be too many")
                                                               .hasMessageContaining("Another condition in the filter helps as well");
                assertThat(JsonSearchMetrics.endedByLimit.getCount()).isEqualTo(refused + 1);
                assertThatThrownBy(() -> page(wide.replace("zorbex", "zorbex aa").replace("\"fuzzy\"", "\"prefix\": true, \"fuzzy\""), 100, null)).hasMessageContaining("is too expensive.");
                assertThat(page(prefix, 100, null)).extracting(row -> row.id).startsWith("start");
                assertThat(lastWarnings).singleElement().asString().contains("Not all words that begin with 'zz' could be looked at");
                // the later pages have the words of the first one
                List<Row> all = page(prefix, 100, null);
                List<Row> paged = new ArrayList<>();
                byte[] state = null;
                do
                {
                    paged.addAll(page(prefix, 3, state));
                    state = lastState;
                }
                while (state != null);
                assertThat(paged).isEqualTo(all);
                flush();
            }
        }
    }

    /**
     * The nodes look for the chosen words again on each page, and may have more words than for the first one. Rows of words
     * that aren't found any more would be missing without a sign.
     */
    @Test
    public void testMoreWordsOnALaterPage()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        for (int i = 0; i < 6; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, '{\"title\": \"zorzz\"}')", "often" + i);
        for (int i = 0; i < 20; i++)
        {
            StringBuilder title = new StringBuilder();
            for (int j = 0; j < 100; j++)
                title.append("zora").append((char) ('a' + i)).append((char) ('a' + j / 26)).append((char) ('a' + j % 26)).append(' ');
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"title\": \"" + title + "\"}");
        }
        String query = select("{\"sort\": {\"$search\": {\"query\": \"zor\", \"path\": \"title\", \"prefix\": true, \"maxExpansions\": 1}}}", 10);
        assertThat(page(query, 2, null)).hasSize(2);
        byte[] state = lastState;
        List<Row> second = page(query, 2, state);
        assertThat(second).hasSize(2);
        // the walk through 2,000 words takes more than a tenth of the first limit, and all of the other one
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 1_000_000))
        {
            assertThat(page(query, 2, state)).isEqualTo(second);
        }
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 100_000))
        {
            assertThatThrownBy(() -> page(query, 2, state)).hasMessageContaining("is too expensive.");
        }
    }

    /**
     * How many rows a filter keeps depends on the token range of a query, also when the answers are kept for some time.
     */
    @Test
    public void testFewRowsInAPartOfTheRing()
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_STATISTICS_VALIDITY_IN_MS, 600_000))
        {
            for (boolean isPartFirst : new boolean[]{ true, false })
            {
                createTableWithIndex("{'text_paths': 'title'}");
                for (int i = 0; i < 12; i++)
                    execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "big" + i, "{\"tenant\": \"big\", \"title\": \"zor" + (char) ('a' + i / 3) + "\"}");
                for (int i = 0; i < 1500; i++)
                    execute("INSERT INTO %s (id, doc) VALUES (?, '{\"tenant\": \"small\", \"title\": \"other\"}')", "small" + i);
                execute("INSERT INTO %s (id, doc) VALUES ('own', '{\"tenant\": \"small\", \"title\": \"zorzz\"}')");
                String whole = select("{\"filter\": {\"tenant\": \"small\"}, \"sort\": {\"$search\": {\"query\": \"zor\", \"path\": \"title\", \"prefix\": true, \"maxExpansions\": 2}}}", 10);
                String part = whole.replace(" LIMIT", " AND token(id) >= token('own') AND token(id) <= token('own') LIMIT");
                for (int i = 0; i < 2; i++)
                {
                    boolean isPart = isPartFirst == (i == 0);
                    long before = JsonSearchMetrics.bestWordsOfPrefix.getCount();
                    assertThat(page(isPart ? part : whole, 100, null)).extracting(row -> row.id).containsExactly("own");
                    assertThat(JsonSearchMetrics.bestWordsOfPrefix.getCount() - before).isEqualTo(isPart ? 0 : 1);
                }
            }
        }
    }

    /**
     * The versions of a row in several sstables are one row, so all words of the few rows count.
     */
    @Test
    public void testFewRowsWrittenAgain()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        for (int version = 0; version < 4; version++)
        {
            for (int i = 0; i < 400; i++)
                execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"tenant\": 1, \"version\": " + version + ", \"title\": \"zor" + (char) ('a' + i % 20) + "\"}");
            flush();
        }
        assertAllWordsCount(400);
    }

    /**
     * The search goes on with all words when the filter keeps more than 1,000 rows by then.
     */
    @Test
    public void testFilterThatKeepsMoreRowsOnALaterPage()
    {
        for (int maxWords : new int[]{ 3, Integer.MAX_VALUE })
        {
            createTableWithIndex("{'text_paths': 'title'}");
            for (int i = 0; i < 990; i++)
                writeForLaterPage(i, i < 10 ? "" : " red shoes");
            String select = select("{\"filter\": {\"tenant\": 1}, \"sort\": {\"$search\": {\"query\": \"zor\", \"path\": \"title\", \"prefix\": true, \"maxExpansions\": 2}}}", 1000);
            NarrowSearches.maxWords(maxWords);
            try
            {
                // the shortest texts are the best ones
                List<Row> rows = page(select, 9, null);
                assertThat(rows).extracting(row -> row.id).allMatch(id -> id.length() == 2);
                byte[] state = lastState;
                for (int i = 990; i < 1100; i++)
                    writeForLaterPage(i, " red shoes");
                rows.addAll(page(select, 1000, state));
                assertThat(rows).extracting(row -> row.id).doesNotHaveDuplicates().hasSize(991);
            }
            finally
            {
                NarrowSearches.reset();
            }
        }
    }

    /** One row of ten doesn't have the word. */
    private void writeForLaterPage(int i, String others)
    {
        String word = i >= 10 && i % 10 == 0 ? "other" : "zor" + (char) ('a' + i % 20);
        execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"tenant\": 1, \"title\": \"" + word + others + "\"}");
    }

    /**
     * A partition has one row, so DISTINCT changes nothing, neither with a limit nor with pages.
     */
    @Test
    public void testDistinctRows()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        for (int version = 0; version < 2; version++)
        {
            for (int i = 0; i < 120; i++)
                execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"tenant\": " + (i + version) % 3 + ", \"price\": " + i % 40 + ", \"title\": \"red shoe" + (char) ('a' + i % 7) + "\"}");
            for (int i = version; i < 120; i += 10)
                execute("DELETE FROM %s WHERE id = ?", "k" + i);
            if (version == 0)
                flush();
        }
        for (String sort : new String[]{ "", ", \"sort\": {\"price\": 1}", ", \"sort\": {\"price\": -1}",
                                         ", \"sort\": {\"$search\": {\"query\": \"red\", \"path\": \"title\"}}",
                                         ", \"sort\": {\"$search\": {\"query\": \"sho\", \"path\": \"title\", \"prefix\": true, \"maxExpansions\": 2}}" })
        {
            for (int limit : new int[]{ 7, 1000 })
            {
                String all = "SELECT id" + select("{\"filter\": {\"tenant\": 1}" + sort + '}', limit).substring("SELECT id, doc, note".length());
                List<String> expected = idsOfPages(all, 1000);
                assertThat(expected).as(all).hasSize(Math.min(limit, 36));
                for (int pageSize : new int[]{ 1, 5, 1000 })
                {
                    assertThat(idsOfPages(all, pageSize)).as(all + ", " + pageSize).isEqualTo(expected);
                    assertThat(idsOfPages(all.replace("SELECT", "SELECT DISTINCT"), pageSize)).as("DISTINCT, " + all + ", " + pageSize).isEqualTo(expected);
                }
            }
        }
    }

    /**
     * As the parts of a document that is written again in other parts.
     */
    @Test
    public void testFewRowsBesideDeletedOnes()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        for (int version = 0; version < 4; version++)
        {
            for (int i = 0; i < 400; i++)
            {
                if (version > 0)
                    execute("DELETE FROM %s WHERE id = ?", version - 1 + "k" + i);
                execute("INSERT INTO %s (id, doc) VALUES (?, ?)", version + "k" + i, "{\"tenant\": 1, \"title\": \"zor" + (char) ('a' + i % 20) + "\"}");
            }
            flush();
        }
        assertAllWordsCount(400);
    }

    /**
     * The index finds all rows, and the filter excludes most of them by their keys.
     */
    @Test
    public void testRowsOfOtherKeysAreNotRead()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        for (int i = 0; i < 300; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, String.format("{\"tenant\": %d, \"price\": %d, \"title\": \"shoe\"}", i % 2, i));
        for (int state = 0; state < 2; state++)
        {
            for (String sort : new String[]{ "", ", \"sort\": {\"price\": 1}", ", \"sort\": {\"$search\": {\"query\": \"shoe\", \"path\": \"title\"}}" })
            {
                assertRowsRead("{\"filter\": {\"_id\": {\"$in\": [\"k7\", \"k108\", \"k209\", \"none\"]}}" + sort + '}', 3, "k7", "k108", "k209");
                assertRowsRead("{\"filter\": {\"tenant\": 1, \"_id\": {\"$gte\": \"k298\", \"$lt\": \"k30\"}}" + sort + '}', 3, "k299", "k3");
                // the other condition can keep each row
                assertRowsRead("{\"filter\": {\"$or\": [{\"price\": {\"$gte\": 0}}, {\"_id\": \"k7\"}]}" + sort + '}', 300, IntStream.range(0, 300).mapToObj(i -> "k" + i).toArray(String[]::new));
            }
            flush();
        }
    }

    /**
     * The words are only looked up for the rows of the partitions, however many others have them.
     */
    @Test
    public void testWordInNamedPartitions()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        for (int i = 0; i < 12_000; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"title\": \"shoe" + " box".repeat(i % 5) + "\"}");
        flush();
        String select = select("{\"sort\": {\"$search\": {\"query\": \"shoe box\", \"path\": \"title\"}}}", 10).replace("WHERE ", "WHERE id IN ('k7', 'k5008', 'k11009') AND ");
        try (WithProperties limit = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 50_000))
        {
            assertThat(idsOfPages(select, 10)).containsExactlyInAnyOrder("k7", "k5008", "k11009");
        }
    }

    /**
     * The rows that a filter names are far from the beginning of each order, and the steps wouldn't last for the way there or through all keys.
     */
    @Test
    public void testNamedRows()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        String insert = "INSERT INTO %s (id, doc) VALUES (?, ?)";
        // older documents of the rows are at other places
        for (int i : new int[]{ 10007, 10008, 10409, 10610, 10811 })
            execute(insert, "k" + i, "{\"tenant\": 1, \"price\": 1, \"title\": \"shoe\"}");
        flush();
        for (int i = 0; i < 12_000; i++)
            execute(insert, "k" + i, String.format("{\"tenant\": %d, \"price\": %d, \"title\": \"shoe%s\"}", i % 2, i, " box".repeat(i / 2000)));
        execute(insert, "k10811", "{\"tenant\": 1, \"price\": 11200, \"title\": \"shoe box box box\"}");
        String ids = "\"_id\": {\"$in\": [\"k10409\", \"none\", \"k10007\", \"k10811\", \"k10610\", \"k10409\", \"k10008\"]}";
        for (int state = 0; state < 2; state++)
        {
            try (WithProperties limit = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 250_000))
            {
                for (int pageSize : new int[]{ 1, 2, 5, 100 })
                {
                    String words = ", \"sort\": {\"$search\": {\"query\": \"shoe\", \"path\": \"title\"}}}";
                    assertThat(idsOfPages(select("{\"filter\": {" + ids + "}" + words, 1000), pageSize)).startsWith("k10811").containsExactlyInAnyOrder("k10007", "k10008", "k10409", "k10610", "k10811");
                    assertThat(idsOfPages(select("{\"filter\": {\"tenant\": 1, " + ids + "}" + words, 1000), pageSize)).startsWith("k10811").containsExactlyInAnyOrder("k10007", "k10409", "k10811");
                    String path = ", \"sort\": {\"price\": 1}}";
                    assertThat(idsOfPages(select("{\"filter\": {" + ids + "}" + path, 1000), pageSize)).containsExactly("k10007", "k10008", "k10409", "k10610", "k10811");
                    assertThat(idsOfPages(select("{\"filter\": {\"tenant\": 1, " + ids + "}" + path, 1000), pageSize)).containsExactly("k10007", "k10409", "k10811");
                    assertThat(idsOfPages(select("{\"filter\": {\"_id\": \"k10409\"}" + path, 1000), pageSize)).containsExactly("k10409");
                    assertThat(idsOfPages(select("{\"filter\": {" + ids + "}}", 1000), pageSize)).containsExactlyInAnyOrder("k10007", "k10008", "k10409", "k10610", "k10811");
                    assertThat(idsOfPages(select("{\"filter\": {\"tenant\": 1, " + ids + "}}", 1000), pageSize)).containsExactlyInAnyOrder("k10007", "k10409", "k10811");
                    assertThat(idsOfPages(select("{\"filter\": {\"_id\": \"k10409\"}}", 1000), pageSize)).containsExactly("k10409");
                }
            }
            flush();
        }
    }

    /**
     * Rows with the same value are in the order of their keys in both directions, and those without one are at the other end.
     */
    @Test
    public void testDirectionOfNamedRows()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        String[] prices = { "", "\"price\": 5", "\"price\": 9" };
        for (int i = 0; i < 12_000; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, '{' + prices[i % 3] + '}');
        List<List<String>> named = new ArrayList<>();
        for (int price = 0; price < 3; price++)
        {
            List<String> same = new ArrayList<>();
            for (int i = price; i < 12_000; i += 3)
                same.add("k" + i);
            same.sort(Comparator.comparing(id -> getCurrentColumnFamilyStore().decorateKey(ByteBufferUtil.bytes(id))));
            named.add(same.subList(same.size() - 2, same.size()));
        }
        String ids = named.stream().flatMap(List::stream).sorted().map(id -> '"' + id + '"').collect(Collectors.joining(", "));
        for (int state = 0; state < 2; state++)
        {
            for (int direction : new int[]{ 1, -1 })
            {
                List<String> expected = new ArrayList<>();
                for (int price = 0; price < 3; price++)
                    expected.addAll(named.get(direction == 1 ? price : 2 - price));
                for (int limit : new int[]{ 3, 5, 1000 })
                {
                    String select = select("{\"filter\": {\"_id\": {\"$in\": [" + ids + "]}}, \"sort\": {\"price\": " + direction + "}}", limit);
                    for (int pageSize : new int[]{ 1, 4, 100 })
                        assertThat(idsOfPages(select, pageSize)).as("%s, pages of %d", select, pageSize).isEqualTo(expected.subList(0, Math.min(limit, expected.size())));
                }
            }
            flush();
        }
    }

    /**
     * The query names some partitions and its filter some keys. Only the rows that are among both are in the answer.
     */
    @Test
    public void testNamedRowsInNamedPartitions()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        for (int i = 0; i < 300; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, String.format("{\"tenant\": %d, \"price\": %d, \"title\": \"shoe\"}", i % 2, i));
        for (int state = 0; state < 2; state++)
        {
            for (String sort : new String[]{ "", ", \"sort\": {\"price\": -1}", ", \"sort\": {\"$search\": {\"query\": \"shoe\", \"path\": \"title\"}}" })
            {
                String named = "{\"filter\": {\"_id\": {\"$in\": [\"k209\", \"k8\", \"k7\", \"k209\", \"none\"]}}" + sort + '}';
                for (int pageSize : new int[]{ 1, 100 })
                {
                    assertThat(idsOfPages(inPartitions(named, "'k7', 'k209', 'k10', 'k7'"), pageSize)).as(named).containsExactlyInAnyOrder("k7", "k209");
                    assertThat(idsOfPages(inPartitions(named, "'k10', 'k11'"), pageSize)).as(named).isEmpty();
                    assertThat(idsOfPages(inPartitions(named, "'k8'"), pageSize)).as(named).containsExactly("k8");
                }
                // without an order so few rows are read instead of tested, and in an order the one with the other tenant isn't
                assertRowsRead("{\"filter\": {\"tenant\": 1, \"_id\": {\"$in\": [\"k7\", \"k8\", \"k209\", \"none\"]}}" + sort + '}', sort.isEmpty() ? 3 : 2, "k7", "k209");
            }
            flush();
        }
    }

    private String inPartitions(String expression, String partitions)
    {
        return select(expression, 100).replace("WHERE ", "WHERE id IN (" + partitions + ") AND ");
    }

    /**
     * The keys of the entries are spread over the pages with the keys of rows, so nearly each of them opens another one.
     */
    @Test
    public void testStepsOfPagesOfKeys()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        for (int i = 0; i < 12_000; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"price\": " + i + '}');
        flush();
        String names = IntStream.range(0, 1000).mapToObj(i -> "\"k" + 11 * i + '"').collect(Collectors.joining(", ", "{\"filter\": {\"_id\": {\"$in\": [", "]}}, \"sort\": {\"price\": 1}}"));
        try (WithProperties limit = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 1_500_000))
        {
            assertThatThrownBy(() -> page(select("{\"filter\": {\"_id\": {\"$lt\": \"a\"}}, \"sort\": {\"price\": 1}}", 10), 10, null))
                .hasMessageContaining("is too expensive. The order by 'price' may go through many rows that the filter leaves out.");
            assertThat(page(select(names, 10), 10, null)).hasSize(10);
        }
        try (WithProperties limit = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 300_000))
        {
            assertThatThrownBy(() -> page(select(names, 10), 10, null)).hasMessageContaining("is too expensive.");
        }
    }

    /**
     * The keys that a filter names, in the other forms that a filter can have, and with words that aren't given in full.
     */
    @Test
    public void testNamedRowsInOtherFilters()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        for (int i = 0; i < 400; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, String.format("{\"tenant\": %d, \"price\": %d, \"title\": \"zor%c%c\"}", i % 2, i, 'a' + i % 20, 'a' + i / 20));
        String ids = "{\"_id\": {\"$in\": [\"k7\", \"k108\", \"k209\", \"none\"]}}";
        for (int state = 0; state < 2; state++)
        {
            for (String sort : new String[]{ "", ", \"sort\": {\"price\": -1}", ", \"sort\": {\"$search\": {\"query\": \"zor\", \"prefix\": true, \"path\": \"title\"}}",
                                             ", \"sort\": {\"$search\": {\"query\": \"zor\", \"prefix\": true, \"path\": \"title\", \"maxExpansions\": 2}}" })
            {
                for (int pageSize : new int[]{ 1, 2, 1000 })
                {
                    assertThat(idsOfPages(select("{\"filter\": " + ids + sort + '}', 1000), pageSize)).as(sort).containsExactlyInAnyOrder("k7", "k108", "k209");
                    assertThat(idsOfPages(select("{\"filter\": {\"$or\": [" + ids + ", {\"price\": 300}]}" + sort + '}', 1000), pageSize)).as(sort).containsExactlyInAnyOrder("k7", "k108", "k209", "k300");
                    assertThat(idsOfPages(select("{\"filter\": {\"price\": {\"$lt\": 9}, \"$not\": " + ids + "}" + sort + '}', 1000), pageSize)).as(sort)
                                                                                                                                         .containsExactlyInAnyOrder("k0", "k1", "k2", "k3", "k4", "k5", "k6", "k8");
                    assertThat(idsOfPages(select("{\"filter\": {\"_id\": {\"$in\": []}}" + sort + '}', 1000), pageSize)).as(sort).isEmpty();
                }
            }
            // k7 is zorha, k108 zorif and k209 zorjk, and a word of six letters can have two edits
            String near = "{\"filter\": " + ids + ", \"sort\": {\"$search\": {\"query\": \"%s\", \"fuzzy\": {\"maxEdits\": 2}, \"path\": \"title\", \"maxExpansions\": 2}}}";
            assertThat(idsOfPages(select(String.format(near, "zorhb"), 1000), 2)).containsExactly("k7");
            assertThat(idsOfPages(select(String.format(near, "zorhaf"), 1000), 2)).containsExactly("k7", "k108");
            flush();
        }
    }

    /**
     * To find the rows of many partitions takes more than the small limit of the search for the words that aren't among the best ones, which would be left out then.
     */
    @Test
    public void testOtherWordsInManyPartitions()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        for (int i = 0; i < 1200; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, String.format("{\"title\": \"zor%c%c\"}", 'a' + i % 20, 'a' + i / 20 % 2));
        flush();
        String select = select("{\"sort\": {\"$search\": {\"query\": \"zor\", \"prefix\": true, \"path\": \"title\", \"maxExpansions\": 2}}}", 1000)
                        .replace("WHERE ", IntStream.range(0, 1200).mapToObj(i -> "'k" + i + '\'').collect(Collectors.joining(", ", "WHERE id IN (", ") AND ")));
        try (WithProperties limit = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 40_000_000))
        {
            assertThat(page(select, 1000, null)).hasSize(1000);
            assertThat(lastWarnings).isEmpty();
        }
    }

    /**
     * No sstable has the keys, though they are among those that it could have, so nothing but its filter is asked.
     */
    @Test
    public void testStepsOfKeysThatAreNotThere()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        for (int sstable = 0; sstable < 3; sstable++)
        {
            for (int i = 0; i < 200; i++)
                execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + sstable + '_' + i, "{\"price\": " + i + '}');
            flush();
        }
        String select = select(IntStream.range(0, 1000).mapToObj(i -> "\"none" + i + '"').collect(Collectors.joining(", ", "{\"filter\": {\"_id\": {\"$in\": [", "]}}, \"sort\": {\"price\": 1}}")), 10);
        try (WithProperties limit = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 100_000))
        {
            assertThatThrownBy(() -> page(select, 10, null)).hasMessageContaining("is too expensive.");
        }
        try (WithProperties limit = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 250_000))
        {
            assertThat(page(select, 10, null)).isEmpty();
        }
    }

    /**
     * The table keeps the larger one of two documents with the same write time. Of writes at the same time the index can get the other one last.
     */
    @Test
    public void testNamedRowWithTwoDocumentsOfOneTime()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        for (int i = 0; i < 3000; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"tenant\": 1, \"price\": " + i + '}');
        execute("INSERT INTO %s (id, doc) VALUES ('twice', '{\"tenant\": 2, \"price\": 5}') USING TIMESTAMP 1000");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        JsonIndex json = (JsonIndex) cfs.indexManager.getIndexByName(index);
        ColumnMetadata column = cfs.metadata().getColumn(ByteBufferUtil.bytes("doc"));
        try (WriteContext context = cfs.keyspace.getWriteHandler().createContextForIndexing())
        {
            Index.Indexer indexer = json.indexerFor(cfs.decorateKey(ByteBufferUtil.bytes("twice")), RegularAndStaticColumns.of(column), null, context, IndexTransaction.Type.UPDATE,
                                                    cfs.getCurrentMemtable());
            indexer.begin();
            indexer.insertRow(BTreeRow.singleCellRow(Clustering.EMPTY, BufferCell.live(column, 1000, ByteBufferUtil.bytes("{\"tenant\": 1, \"price\": 7}"))));
            indexer.finish();
            indexer.afterPut();
        }
        for (int state = 0; state < 2; state++)
        {
            for (String sort : new String[]{ "", ", \"sort\": {\"price\": 1}", ", \"sort\": {\"price\": -1}" })
            {
                assertThat(idsOfPages(select("{\"filter\": {\"_id\": {\"$in\": [\"twice\", \"k7\"]}}" + sort + '}', 10), 10)).as(sort).containsExactlyInAnyOrder("twice", "k7");
                assertThat(idsOfPages(select("{\"filter\": {\"tenant\": 2, \"_id\": {\"$in\": [\"twice\", \"k7\"]}}" + sort + '}', 10), 10)).as(sort).containsExactly("twice");
                assertThat(idsOfPages(select("{\"filter\": {\"tenant\": 1, \"_id\": {\"$in\": [\"twice\", \"k7\"]}}" + sort + '}', 10), 10)).as(sort).containsExactly("k7");
            }
            flush();
        }
    }

    /**
     * A search finds what was there when it began, also if a newer document of the row has come since.
     */
    @Test
    public void testNamedRowWrittenDuringASearch() throws Exception
    {
        createTableWithIndex("{'text_paths': 'title'}");
        for (int i = 0; i < 3000; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"price\": " + i + '}');
        AbstractJsonIndex json = (AbstractJsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index);
        JsonExpression expression = json.customExpressionFor(currentTableMetadata(), ByteBufferUtil.bytes("{\"sort\": {\"price\": 1}}"));
        List<AbstractBounds<PartitionPosition>> partitions = new ArrayList<>();
        for (String id : List.of("k7", "k1008", "k2009"))
        {
            DecoratedKey key = getCurrentColumnFamilyStore().decorateKey(ByteBufferUtil.bytes(id));
            partitions.add(new Bounds<>(key, key));
        }
        partitions.sort((left, right) -> left.left.compareTo(right.left));
        try (SortedEntries entries = json.sortedEntries(expression, partitions, null, 10, FBUtilities.nowInSeconds(), steps -> {}))
        {
            execute("INSERT INTO %s (id, doc) VALUES ('k1008', '{\"price\": 5000}')");
            List<String> found = new ArrayList<>();
            for (SortedEntries.Entry entry = entries.next(); entry != null; entry = entries.next())
                found.add(ByteBufferUtil.string(entry.place.key.partitionKey.getKey()));
            assertThat(found).containsExactly("k7", "k1008", "k2009");
        }
    }

    private void assertRowsRead(String expression, int most, String... expected)
    {
        Histogram reads = getCurrentColumnFamilyStore().metric.sstablesPerReadHistogram.tableOrKeyspaceHistogram();
        long before = reads.getCount();
        assertThat(page(select(expression, 1000), 1000, null)).extracting(row -> row.id).as(expression).containsExactlyInAnyOrder(expected);
        assertThat(reads.getCount() - before).as(expression).isBetween((long) expected.length, (long) most);
    }

    /**
     * The keys that a filter names are few rows beside a wide condition, also when each row needs only one of both.
     */
    @Test
    public void testFewRowsOfNamedKeysOrAnotherCondition()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        Set<Integer> named = new TreeSet<>();
        for (int i = 0; i < 3500; i += 7)
            named.add(i);
        String keys = named.stream().map(i -> "\"k" + i + '"').collect(Collectors.joining(", ", "{\"_id\": {\"$in\": [", "]}}"));
        for (int i = 0; i < 3000; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, String.format("{\"tenant\": %d, \"shelf\": \"s%d\", \"title\": \"zor%c\"}", i % 2, i % 100, 'a' + i % 20));

        String ofTenant = "{\"tenant\": 1, \"$or\": [" + keys + ", {\"shelf\": \"s5\"}]";
        String match = "{\"title\": {\"$match\": {\"query\": \"zorb\", \"fuzzy\": {}}}}";
        for (int state = 0; state < 2; state++)
        {
            for (String words : new String[]{ "\"query\": \"zor\", \"prefix\": true", "\"query\": \"zorb\", \"fuzzy\": {}" })
            {
                assertAllWordsCount(ofTenant + '}', words, i -> i % 2 == 1 && (named.contains(i) || i % 100 == 5));
                assertAllWordsCount(ofTenant + ", \"$and\": [" + match + "]}", words, i -> i % 2 == 1 && (named.contains(i) || i % 100 == 5));
                assertAllWordsCount("{\"$or\": [{\"$and\": [{\"shelf\": \"s6\"}, " + match + "]}, " + keys + "]}", words, i -> named.contains(i) || i % 100 == 6);
                assertAllWordsCount("{\"tenant\": 1, \"$and\": [" + keys + "]}", words, i -> i % 2 == 1 && named.contains(i));
            }
            flush();
        }
    }

    private void assertAllWordsCount(String filter, String words, IntPredicate isExpected)
    {
        String select = select("{\"filter\": " + filter + ", \"sort\": {\"$search\": {" + words + ", \"path\": \"title\", \"maxExpansions\": 2}}}", 1000);
        List<String> expected = IntStream.range(0, 3000).filter(isExpected).mapToObj(i -> "k" + i).collect(Collectors.toList());
        assertThat(page(select, 1000, null)).extracting(row -> row.id).as(filter).containsExactlyInAnyOrderElementsOf(expected);
    }

    private void assertAllWordsCount(int rows)
    {
        String select = select("{\"filter\": {\"tenant\": 1}, \"sort\": {\"$search\": {\"query\": \"zor\", \"path\": \"title\", \"prefix\": true, \"maxExpansions\": 2}}}", 1000);
        assertThat(page(select, 1000, null)).hasSize(rows);
    }

    /**
     * A path has its number in the weights, which means another path in an index with other options.
     */
    @Test
    public void testPagingStateOfAnIndexWithOtherOptions()
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        createRows(SearchExamples.PRODUCTS);
        String create = "CREATE CUSTOM INDEX other_options ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': '";
        byte[] state = null;
        // the last two cut the word in the same way
        for (String options : new String[]{ "title, brand'}", "brand, title'}", "title, brand'}", "title, brand', 'index_analyzer': 'english'}" })
        {
            index = createIndex(create + options);
            String query = select("{\"sort\": {\"$search\": {\"query\": \"red\", \"path\": [\"title\", \"brand\"]}}}", 10);
            if (state != null)
                assertStateRefused(query, state);
            assertThat(page(query, 1, null)).hasSize(1);
            state = lastState;
            assertThat(page(query, 1, state)).hasSize(1);
            dropIndex("DROP INDEX %s." + index);
        }
    }

    /**
     * Fewer of the words of a prefix than the search allows fit into the message.
     */
    @Test
    public void testLongWords()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        for (int i = 0; i < 25; i++)
        {
            StringBuilder title = new StringBuilder();
            for (int j = 0; j < 25; j++)
                title.append("zor").append((char) ('a' + i)).append((char) ('a' + j)).append("q".repeat(200)).append(' ');
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"title\": \"" + title + "\"}");
        }
        String search = select("{\"sort\": {\"$search\": {\"query\": \"zor\", \"path\": \"title\", \"prefix\": true}}}", 100);
        assertThat(idsOfPages(search, 2)).hasSize(25).doesNotHaveDuplicates();
        assertThat(page(search, 100, null)).hasSize(25);
        assertThat(lastWarnings).isEmpty();
    }

    @Test
    public void testTitleWithAChosenWordAndAnotherCompletion()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        execute("INSERT INTO %s (id, doc) VALUES ('both', '{\"title\": \"apple apply\"}')");
        execute("INSERT INTO %s (id, doc) VALUES ('one', '{\"title\": \"apple\"}')");
        execute("INSERT INTO %s (id, doc) VALUES ('other', '{\"title\": \"apricot\"}')");

        String query = select("{\"sort\": {\"$search\": {\"query\": \"app\", \"path\": \"title\", \"prefix\": true, \"maxExpansions\": 1}}}", 10);
        assertThat(idsOfPages(query, 2)).containsExactlyInAnyOrder("one", "both");
    }

    /**
     * The rows of the best words come first when too many match a pattern, on all pages of the same ones, and the client gets their
     * hashes alone.
     */
    @Test
    public void testPagesOfChosenWords()
    {
        for (boolean isFlushed : new boolean[]{ false, true })
        {
            createTenants();
            for (int i = 0; i < 5; i++)
                execute("INSERT INTO %s (id, doc) VALUES (?, '{\"title\": \"shoesecret\"}')", "often" + i);
            for (int i = 0; i < 4; i++)
                execute("INSERT INTO %s (id, doc) VALUES (?, '{\"title\": \"shoelace\"}')", "lace" + i);
            if (isFlushed)
                flush();

            String query = select("{\"sort\": {\"$search\": {\"query\": \"shoe\", \"path\": \"title\", \"prefix\": true, \"maxExpansions\": 2}}}", 100);
            List<String> ids = new ArrayList<>();
            byte[] state = null;
            do
            {
                page(query, 2, state).forEach(row -> ids.add(row.id));
                assertThat(lastWarnings).isEmpty();
                state = lastState;
                if (state != null)
                    assertThat(new String(state, StandardCharsets.ISO_8859_1)).doesNotContain("secret").doesNotContain("shoelace");
                // soon the most frequent one
                for (int i = 0; i < 3; i++)
                    execute("INSERT INTO %s (id, doc) VALUES (?, '{\"title\": \"shoenew\"}')", "new" + ids.size() + '-' + i);
            }
            while (state != null);
            assertThat(ids).hasSize(100).doesNotHaveDuplicates();
            assertThat(ids.subList(0, 9)).allMatch(id -> id.startsWith("often") || id.startsWith("lace"));
        }
    }

    @Test
    public void testCountsAfterCompaction()
    {
        for (long seed = firstSeed(); seed < firstSeed() + 4; seed++)
        {
            createTableWithIndex(RandomTextTable.INDEX_OPTIONS);
            RandomTextTable writes = new RandomTextTable(new Random(seed), 30);
            JsonTableModel table = new JsonTableModel();
            for (int i = 0; i < 200; i++)
            {
                write(table, writes.write());
                if (i % 80 == 0)
                    flush();
            }
            flush();
            compact();
            for (int i = 0; i < 40; i++)
            {
                TextModel.Search search = writes.query().search;
                if (search != null)
                    assertThat(counts(search)).as("seed %s, %s", seed, search.sort()).isEqualTo(TextModel.Counts.of(search, table.rows()));
            }
        }
    }

    @Test
    public void testRandomWritesAndSearches()
    {
        for (long seed = firstSeed(); seed < firstSeed() + 9; seed++)
            runRandom(seed);
    }

    private void runRandom(long seed)
    {
        JsonTableModel table = createTableForRandomQueries(seed % 3 == 0);
        createTextIndex(RandomTextTable.INDEX_OPTIONS);
        Random random = new Random(seed);
        RandomTextTable writes = new RandomTextTable(random, 5 + random.nextInt(60));
        for (int round = 0; round < 10; round++)
        {
            for (int i = random.nextInt(60); i > 0; i--)
                write(table, writes.write());
            int step = random.nextInt(10);
            if (step < 5)
                flush();
            else if (step == 5)
                compact();
            for (int i = 0; i < 15; i++)
            {
                boolean oneCompletion = i == 0 && seed % 3 == 0;
                Query query = oneCompletion ? RandomTextTable.oneCompletion() : writes.query();
                int pageSize = oneCompletion ? 1 : PAGE_SIZES[random.nextInt(PAGE_SIZES.length)];
                String message = "seed " + seed + ", round " + round + ", pages of " + pageSize + ", " + query;
                if (query.search == null)
                {
                    List<Row> rows = new ArrayList<>();
                    byte[] state = null;
                    do
                    {
                        rows.addAll(page(query.cql(index), pageSize, state));
                        state = lastState;
                    }
                    while (state != null);
                    JsonTableModel.assertSameRows(message, query.select(table.rows()), rows);
                    continue;
                }

                TextModel model = new TextModel(query.search, counts(query.search), query.isInParts());
                Row last = null;
                int remaining = query.limit;
                byte[] state = null;
                do
                {
                    List<Row> page = page(query.cql(index), pageSize, state);
                    model.assertPage(message + ", " + remaining + " left", query.filter(table.rows()), last, Math.min(pageSize, remaining), page);
                    last = page.isEmpty() ? last : page.get(page.size() - 1);
                    remaining -= page.size();
                    state = lastState;
                    if (state == null && page.size() == pageSize)
                        assertThat(remaining).as(message).isZero();
                    for (int j = random.nextInt(9) - 5; j > 0; j--)
                        write(table, writes.write());
                }
                while (state != null);
            }
        }
    }
}
