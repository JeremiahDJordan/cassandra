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

import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import javax.annotation.Nullable;

import com.datastax.driver.core.exceptions.InvalidQueryException;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.JsonCQLTester;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.plan.KeyFilter;
import org.apache.cassandra.index.sai.plan.Plan;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexSearcher;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.service.reads.trie.TrieCoordinatorExecutor;
import org.apache.cassandra.service.reads.trie.TrieReadResult;
import org.apache.cassandra.transport.Dispatcher;

import static org.apache.cassandra.config.CassandraRelevantProperties.JSON_INDEX_NAMED_PARTITIONS;
import static org.apache.cassandra.config.CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT;
import static org.apache.cassandra.config.CassandraRelevantProperties.JSON_INDEX_VECTORS_BY_SAI;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * JSON expressions as filters in the plan of a search for the nearest vectors.
 */
public class JsonFilterOfVectorsTest extends JsonCQLTester
{
    private static final int DIMENSION = 16;

    /** Flushes its table before or after it takes its view for a filter, which is before the vector index takes its own. */
    public static class FlushedJsonIndex extends JsonIndex
    {
        private static boolean flushesBefore;
        private static boolean flushesAfter;

        public FlushedJsonIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        @Nullable
        public KeyFilter keyFilter(RowFilter.CustomExpression expression, List<AbstractBounds<PartitionPosition>> ranges, PrimaryKey.Factory keys, QueryContext context)
        {
            if (flushesBefore)
                baseCfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            KeyFilter filter = super.keyFilter(expression, ranges, keys, context);
            if (flushesAfter)
                baseCfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            return filter;
        }
    }

    private static final class Item
    {
        private int kind;
        private boolean isDocument;
        private float[] vector;
    }

    private final Random random = new Random(20261228);
    private final Map<String, Item> model = new TreeMap<>();
    private WithProperties properties;
    private String index;

    @Before
    public void useIndexOfVectors()
    {
        properties = new WithProperties().set(JSON_INDEX_VECTORS_BY_SAI, true);
    }

    @After
    public void restoreProperties()
    {
        properties.close();
    }

    private void createTableWithIndexes(Class<?> indexClass)
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, embedding vector<float, " + DIMENSION + ">, note text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass.getName() + '\'');
        createIndex("CREATE CUSTOM INDEX ON %s (embedding) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'cosine'}");
        model.clear();
    }

    private float[] randomVector()
    {
        float[] vector = new float[DIMENSION];
        for (int i = 0; i < DIMENSION; i++)
            vector[i] = (float) random.nextGaussian();
        return vector;
    }

    private static Vector<Float> cqlVector(float[] values)
    {
        Float[] boxed = new Float[values.length];
        for (int i = 0; i < values.length; i++)
            boxed[i] = values[i];
        return new Vector<>(boxed);
    }

    private void writeDocument(String id, int kind)
    {
        Item item = model.computeIfAbsent(id, i -> new Item());
        item.isDocument = true;
        item.kind = kind;
        execute("UPDATE %s SET doc = ? WHERE id = ?", document(kind), id);
    }

    private static String document(int kind)
    {
        return "{\"kind\": " + kind + ", \"name\": \"a long name with the number " + kind + "\", \"deep\": {\"tags\": [\"t" + kind % 10 + "\", \"all\"]}}";
    }

    private void writeVector(String id, float[] vector)
    {
        model.computeIfAbsent(id, i -> new Item()).vector = vector;
        execute("UPDATE %s SET embedding = ? WHERE id = ?", cqlVector(vector), id);
    }

    private static double cosine(float[] a, float[] b)
    {
        double product = 0;
        double ofA = 0;
        double ofB = 0;
        for (int i = 0; i < a.length; i++)
        {
            product += (double) a[i] * b[i];
            ofA += (double) a[i] * a[i];
            ofB += (double) b[i] * b[i];
        }
        return product / Math.sqrt(ofA * ofB);
    }

    private List<String> nearest(Predicate<Item> filter, float[] query, int limit)
    {
        return model.entrySet().stream()
                    .filter(e -> e.getValue().isDocument && e.getValue().vector != null && filter.test(e.getValue()))
                    .sorted(Comparator.comparingDouble(e -> -cosine(e.getValue().vector, query)))
                    .limit(limit)
                    .map(Map.Entry::getKey)
                    .collect(Collectors.toList());
    }

    private String select(int limit)
    {
        return "SELECT id FROM %s WHERE expr(" + index + ", ?) ORDER BY embedding ANN OF ? LIMIT " + limit;
    }

    private List<String> search(String filter, float[] query, int limit)
    {
        return execute(select(limit), "{\"filter\": " + filter + '}', cqlVector(query)).stream().map(row -> row.getString("id")).collect(Collectors.toList());
    }

    private void assertFindsNearest(String filter, Predicate<Item> matches, double recall)
    {
        int found = 0;
        int wanted = 0;
        for (int i = 0; i < 10; i++)
        {
            float[] query = randomVector();
            List<String> ids = search(filter, query, 10);
            List<String> nearest = nearest(matches, query, 10);
            assertThat(ids).as(filter).hasSameSizeAs(nearest).doesNotHaveDuplicates().allMatch(id -> model.get(id).isDocument && matches.test(model.get(id)));
            wanted += nearest.size();
            nearest.retainAll(ids);
            found += nearest.size();
        }
        assertThat((double) found).as(filter).isGreaterThanOrEqualTo(recall * wanted);
    }

    @Test
    public void testFilters()
    {
        createTableWithIndexes(JsonIndex.class);
        for (int i = 0; i < 6000; i++)
        {
            writeDocument("c" + i, i % 200);
            writeVector("c" + i, randomVector());
            if (i % 2500 == 2000)
                flush();
        }
        for (int i = 0; i < 3; i++)
        {
            assertFindsNearest("{\"kind\": 7}", item -> item.kind == 7, 1);
            assertFindsNearest("{\"kind\": {\"$lt\": 4}}", item -> item.kind < 4, 1);
            assertFindsNearest("{\"kind\": 1000}", item -> false, 1);
            assertFindsNearest("{\"deep.tags\": \"t3\"}", item -> item.kind % 10 == 3, 0.9);
            assertFindsNearest("{\"kind\": {\"$lt\": 100}}", item -> item.kind < 100, 0.9);
            assertFindsNearest("{}", item -> true, 0.9);
            // rows with other documents and vectors, in the order of the round, and some without
            for (int j = 0; j < 600; j++)
            {
                String id = "c" + random.nextInt(6000);
                if (j % 2 == 0)
                    writeDocument(id, random.nextInt(200));
                if (j % 3 != 0)
                    writeVector(id, randomVector());
                if (j % 2 == 1)
                    writeDocument(id, random.nextInt(200));
            }
            execute("DELETE doc FROM %s WHERE id = 'c1'");
            model.get("c1").isDocument = false;
            execute("DELETE FROM %s WHERE id = ?", "c" + (10 + i));
            model.remove("c" + (10 + i));
            if (i == 1)
                compact();
        }
    }

    /**
     * The vector in the text of the expression gives the same answer as the one in ORDER BY.
     */
    @Test
    public void testVectorInExpression() throws Throwable
    {
        createTableWithIndexes(JsonIndex.class);
        for (int i = 0; i < 1000; i++)
        {
            writeDocument("c" + i, i % 20);
            writeVector("c" + i, randomVector());
            if (i == 600)
                flush();
        }
        try (WithProperties properties = new WithProperties().set(JSON_INDEX_NAMED_PARTITIONS, true))
        {
            String[] partitions = { "", "id = 'c7' AND ", "id IN ('c3', 'c4', 'c5', 'c23', 'c900', 'none') AND " };
            for (String filter : new String[]{ "{}", "{\"kind\": 3}", "{\"kind\": {\"$lt\": 15}}" })
            {
                for (String partition : partitions)
                {
                    for (String columns : new String[]{ "id", "*", "id, doc", "id, embedding" })
                    {
                        float[] query = randomVector();
                        String select = "SELECT " + columns + " FROM %s WHERE " + partition + "expr(" + index + ", ?)";
                        String text = "{\"filter\": " + filter + ", \"sort\": {\"$vector\": " + java.util.Arrays.toString(query) + "}}";
                        UntypedResultSet expected = execute(select + " ORDER BY embedding ANN OF ? LIMIT 10", "{\"filter\": " + filter + '}', cqlVector(query));
                        UntypedResultSet result = execute(select + " LIMIT 10", text);
                        assertThat(result.metadata()).isEqualTo(expected.metadata());
                        assertThat(getRows(result)).isDeepEqualTo(getRows(expected));
                        assertThat(getRows(QueryProcessor.executeInternal(formatQuery(select + " LIMIT 10"), text))).isDeepEqualTo(getRows(expected));
                    }
                }
            }
        }
        String text = "{\"sort\": {\"$vector\": " + java.util.Arrays.toString(randomVector()) + "}}";
        assertInvalidMessage("The query has two orders", select(5), text, cqlVector(randomVector()));
        assertInvalidMessage("LIMIT", "SELECT id FROM %s WHERE expr(" + index + ", ?)", text);
        assertInvalidMessage("LIMIT", "SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 1001", text);
        assertInvalidMessage(SelectStatement.TOPK_AGGREGATION_ERROR, "SELECT count(*) FROM %s WHERE expr(" + index + ", ?) LIMIT 5", text);
    }

    /**
     * Many of the nearest entries are of vectors that were overwritten.
     */
    @Test
    public void testManyReplacedVectors()
    {
        createTableWithIndexes(JsonIndex.class);
        float[] query = randomVector();
        for (int i = 0; i < 1500; i++)
        {
            writeDocument("c" + i, i % 2);
            writeVector("c" + i, i < 700 ? query.clone() : randomVector());
        }
        flush();
        for (int i = 0; i < 700; i++)
            writeVector("c" + i, randomVector());
        for (int i = 0; i < 2; i++)
        {
            List<String> ids = search("{\"kind\": 1}", query, 50);
            assertThat(ids).hasSize(50).doesNotHaveDuplicates().allMatch(id -> model.get(id).kind == 1);
            List<String> nearest = nearest(item -> item.kind == 1, query, 50);
            nearest.retainAll(ids);
            assertThat(nearest).hasSizeGreaterThanOrEqualTo(45);
            flush();
        }
    }

    @Test
    public void testFlushBetweenTheViews()
    {
        createTableWithIndexes(FlushedJsonIndex.class);
        try
        {
            for (int i = 0; i < 40; i++)
            {
                for (int j = 0; j < 30; j++)
                {
                    writeDocument("c" + i + '_' + j, j % 3);
                    writeVector("c" + i + '_' + j, randomVector());
                }
                FlushedJsonIndex.flushesBefore = i % 4 == 1 || i % 4 == 3;
                FlushedJsonIndex.flushesAfter = i % 4 >= 2;
                float[] query = randomVector();
                assertThat(search("{\"kind\": 1}", query, 5)).as("%d", i).isEqualTo(nearest(item -> item.kind == 1, query, 5));
            }
        }
        finally
        {
            FlushedJsonIndex.flushesBefore = false;
            FlushedJsonIndex.flushesAfter = false;
        }
    }

    @Test
    public void testPlans()
    {
        createTableWithIndexes(JsonIndex.class);
        for (int i = 0; i < 3000; i++)
        {
            writeDocument("c" + i, i % 1000);
            writeVector("c" + i, randomVector());
        }
        flush();
        assertThat(plan("{\"kind\": 7}").isSearchThenOrderHybrid()).isTrue();
        assertThat(plan("{\"kind\": {\"$lt\": 900}}").isSearchThenOrderHybrid()).isFalse();
        assertThat(plan("{}").isSearchThenOrderHybrid()).isFalse();
    }

    /**
     * The index tells which of the nearest rows match before they are read.
     */
    @Test
    public void testRowsThatAreRead()
    {
        createTableWithIndexes(JsonIndex.class);
        for (int i = 0; i < 3000; i++)
        {
            writeDocument("r" + i, i % 1000);
            writeVector("r" + i, randomVector());
            if (i == 2000)
                flush();
        }
        flush();
        String filter = "{\"kind\": {\"$lt\": 300}}";
        assertThat(plan(filter).isSearchThenOrderHybrid()).isFalse();
        ReadCommand command = command(filter);
        StorageAttachedIndexSearcher searcher = (StorageAttachedIndexSearcher) command.indexQueryPlan().searcherFor(command);
        int found = 0;
        try (ReadExecutionController execution = command.executionController();
             UnfilteredPartitionIterator partitions = searcher.search(execution))
        {
            while (partitions.hasNext())
            {
                partitions.next().close();
                found++;
            }
        }
        assertThat(found).isEqualTo(10);
        assertThat(searcher.queryContext().snapshot().keysFetched).isEqualTo(10);
    }

    private ReadCommand command(String filter)
    {
        return parseReadCommand("SELECT id FROM %s WHERE expr(" + index + ", '{\"filter\": " + filter + "}') ORDER BY embedding ANN OF " + java.util.Arrays.toString(randomVector()) + " LIMIT 10");
    }

    private Plan plan(String filter)
    {
        ReadCommand command = command(filter);
        StorageAttachedIndexSearcher searcher = (StorageAttachedIndexSearcher) command.indexQueryPlan().searcherFor(command);
        try
        {
            return searcher.buildPlan();
        }
        finally
        {
            searcher.abort();
        }
    }

    @Test
    public void testExpensiveFilter() throws Throwable
    {
        createTableWithIndexes(JsonIndex.class);
        for (int i = 0; i < 2000; i++)
        {
            writeDocument("c" + i, i);
            writeVector("c" + i, randomVector());
        }
        flush();
        String values = IntStream.range(0, 1000).mapToObj(i -> Integer.toString(2 * i)).collect(Collectors.joining(", "));
        String wide = "{\"filter\": {\"kind\": {\"$in\": [" + values + "]}}}";
        float[] query = randomVector();
        assertThat(execute(select(10), wide, cqlVector(query))).hasSize(10);
        try (WithProperties limited = new WithProperties().set(JSON_INDEX_SEARCH_STEP_LIMIT, 1000))
        {
            assertThatThrownBy(() -> executeNet("SELECT id FROM %s WHERE expr(" + index + ", '" + wide + "') ORDER BY embedding ANN OF " + java.util.Arrays.toString(query) + " LIMIT 10"))
                .hasMessageContaining("The search on index " + index + " is too expensive.");
        }
        try (WithProperties limited = new WithProperties().set(JSON_INDEX_SEARCH_STEP_LIMIT, 25_000))
        {
            assertThatThrownBy(() -> sessionNet().execute(String.format("SELECT id FROM %s.%s WHERE expr(%s, '{\"filter\": {\"name\": {\"$like\": \"%%word%%\"}}}') ORDER BY embedding ANN OF %s LIMIT 10",
                                                              KEYSPACE, currentTable(), index, java.util.Arrays.toString(query))))
                .isInstanceOf(InvalidQueryException.class)
                .hasMessageContaining("The $like '%word%' at 'name' may have to be compared with too many strings.");
        }
    }

    @Test
    public void testTrieTable() throws Throwable
    {
        SSTableFormat<?, ?> savedFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        boolean savedTrieReadPath = DatabaseDescriptor.isTrieReadPathEnabled();
        DatabaseDescriptor.setSelectedSSTableFormat(TrieTableFormat.getInstance());
        try
        {
            createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, embedding vector<float, " + DIMENSION + ">, note text) WITH memtable = 'trie'");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + '\'');
            createIndex("CREATE CUSTOM INDEX ON %s (embedding) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'cosine'}");
            model.clear();
            requireNetwork();

            for (int i = 0; i < 2000; i++)
            {
                if (i != 5)
                    writeDocument("c" + i, i % 200);
                writeVector("c" + i, randomVector());
                if (i == 1200)
                    flush();
            }
            execute("DELETE doc FROM %s WHERE id = 'c1'");
            model.get("c1").isDocument = false;
            assertThat(getCurrentColumnFamilyStore().getLiveSSTables())
                .isNotEmpty()
                .allMatch(sstable -> sstable.descriptor.getFormat() == TrieTableFormat.getInstance());

            String[] filters = { "{}", "{\"kind\": 7}", "{\"kind\": {\"$lt\": 150}}" };
            for (String filter : filters)
            {
                float[] query = randomVector();
                String vec = Arrays.toString(query);
                String filterExpr = "{\"filter\": " + filter + '}';
                String vectorExpr = "{\"filter\": " + filter + ", \"sort\": {\"$vector\": " + vec + "}}";

                DatabaseDescriptor.setTrieReadPathEnabled(false);
                Object[][] expectedIds = getRows(execute(select(10), filterExpr, cqlVector(query)));
                Object[][] expectedScores = getRows(execute("SELECT id, score() FROM %s WHERE expr(" + index + ", ?) ORDER BY embedding ANN OF ? LIMIT 10", filterExpr, cqlVector(query)));
                Object[][] expectedDocs = getRows(execute("SELECT id, doc FROM %s WHERE expr(" + index + ", ?) ORDER BY embedding ANN OF ? LIMIT 10", filterExpr, cqlVector(query)));

                DatabaseDescriptor.setTrieReadPathEnabled(true);
                String cql = "SELECT id FROM %s WHERE expr(" + index + ", '" + filterExpr + "') ORDER BY embedding ANN OF " + vec + " LIMIT 10";
                try (TrieReadResult trieResult = TrieCoordinatorExecutor.tryExecuteTopKRange((PartitionRangeReadCommand) parseReadCommand(cql),
                                                                                             ConsistencyLevel.ONE,
                                                                                             Dispatcher.RequestTime.forImmediateExecution()))
                {
                    assertThat(trieResult).as(filter).isNotNull();
                }

                assertThat(getRows(execute(select(10), filterExpr, cqlVector(query)))).isDeepEqualTo(expectedIds);
                assertRowsNet(executeNet(cql), expectedIds);
                assertThat(getRows(execute("SELECT id, score() FROM %s WHERE expr(" + index + ", ?) ORDER BY embedding ANN OF ? LIMIT 10", filterExpr, cqlVector(query)))).isDeepEqualTo(expectedScores);
                assertRowsNet(executeNet("SELECT id, score() FROM %s WHERE expr(" + index + ", '" + filterExpr + "') ORDER BY embedding ANN OF " + vec + " LIMIT 10"), expectedScores);
                assertRowsNet(executeNet("SELECT id, doc FROM %s WHERE expr(" + index + ", '" + filterExpr + "') ORDER BY embedding ANN OF " + vec + " LIMIT 10"), expectedDocs);

                assertThat(getRows(execute("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 10", vectorExpr))).isDeepEqualTo(expectedIds);
                assertRowsNet(executeNet("SELECT id FROM %s WHERE expr(" + index + ", '" + vectorExpr + "') LIMIT 10"), expectedIds);
                assertThat(getRows(execute("SELECT id, score() FROM %s WHERE expr(" + index + ", ?) LIMIT 10", vectorExpr))).isDeepEqualTo(expectedScores);
                assertRowsNet(executeNet("SELECT id, score() FROM %s WHERE expr(" + index + ", '" + vectorExpr + "') LIMIT 10"), expectedScores);
            }

            try (WithProperties named = new WithProperties().set(JSON_INDEX_NAMED_PARTITIONS, true))
            {
                float[] query = randomVector();
                String vec = Arrays.toString(query);
                String singleOrder = "SELECT id, score() FROM %s WHERE id = 'c7' AND expr(" + index + ", '{\"filter\": {\"kind\": 7}}') ORDER BY embedding ANN OF " + vec + " LIMIT 10";
                DatabaseDescriptor.setTrieReadPathEnabled(false);
                Object[][] expectedSingle = getRows(execute(singleOrder));
                DatabaseDescriptor.setTrieReadPathEnabled(true);
                assertThat(expectedSingle).hasNumberOfRows(1);
                assertRowsNet(executeNet(singleOrder), expectedSingle);
                assertRowsNet(executeNet("SELECT id FROM %s WHERE id = 'c7' AND expr(" + index + ", '{\"filter\": {\"kind\": 8}}') ORDER BY embedding ANN OF " + vec + " LIMIT 10"));
            }

            String values = IntStream.range(0, 1000).mapToObj(i -> Integer.toString(2 * i)).collect(Collectors.joining(", "));
            String wide = "{\"filter\": {\"kind\": {\"$in\": [" + values + "]}}}";
            float[] query = randomVector();
            DatabaseDescriptor.setTrieReadPathEnabled(true);
            try (WithProperties limited = new WithProperties().set(JSON_INDEX_SEARCH_STEP_LIMIT, 1000))
            {
                assertThatThrownBy(() -> executeNet("SELECT id FROM %s WHERE expr(" + index + ", '" + wide + "') ORDER BY embedding ANN OF " + Arrays.toString(query) + " LIMIT 10"))
                    .isInstanceOf(InvalidQueryException.class)
                    .hasMessageContaining("The search on index " + index + " is too expensive.");
            }
            try (WithProperties limited = new WithProperties().set(JSON_INDEX_SEARCH_STEP_LIMIT, 100))
            {
                assertThatThrownBy(() -> sessionNet().execute(String.format("SELECT id FROM %s.%s WHERE expr(%s, '{\"filter\": {\"name\": {\"$like\": \"%%word%%\"}}}') ORDER BY embedding ANN OF %s LIMIT 10",
                                                                            KEYSPACE, currentTable(), index, Arrays.toString(query))))
                    .isInstanceOf(InvalidQueryException.class)
                    .hasMessageContaining("The $like '%word%' at 'name' may have to be compared with too many strings.");
            }
        }
        finally
        {
            DatabaseDescriptor.setTrieReadPathEnabled(savedTrieReadPath);
            DatabaseDescriptor.setSelectedSSTableFormat(savedFormat);
        }
    }

    @Test
    public void testRefusedQueries() throws Throwable
    {
        createTableWithIndexes(JsonIndex.class);
        createIndex("CREATE CUSTOM INDEX ON %s (note) USING 'StorageAttachedIndex'");
        writeDocument("a", 1);
        writeVector("a", randomVector());
        Object vector = cqlVector(randomVector());
        UntypedResultSet result = execute(select(5).replace("SELECT id", "SELECT *"), "{}", vector);
        assertThat(result).hasSize(1);
        assertThat(result.metadata().stream().map(column -> column.name.toString()).collect(Collectors.toList())).containsExactlyInAnyOrder("id", "doc", "embedding", "note");

        assertInvalidMessage("The query has two orders", select(5), "{\"sort\": {\"kind\": 1}}", vector);
        assertInvalidMessage("another restriction beside the expression", select(5).replace(" ORDER BY", " AND note = 'n' ORDER BY"), "{}", vector);
        assertInvalidMessage("can only have ORDER BY with ANN OF a vector", "SELECT id FROM %s WHERE expr(" + index + ", ?) ORDER BY note LIMIT 5", "{}");
        assertThatThrownBy(() -> execute(select(5), "{\"filter\": 1}", vector)).isInstanceOf(InvalidRequestException.class);
        assertThat(execute(select(5), "{\"filter\": {\"kind\": 2}}", vector)).isEmpty();
        assertThat(execute("SELECT id FROM %s WHERE expr(" + index + ", '{}')")).hasSize(1);
    }
}
