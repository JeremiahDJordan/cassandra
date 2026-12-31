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
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import java.util.function.IntSupplier;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.SimpleStatement;
import org.junit.AfterClass;
import org.junit.BeforeClass;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.JsonCQLTester;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.JsonTableModel.Row;
import org.apache.cassandra.index.json.JsonTableModel.Write;
import org.apache.cassandra.index.json.RandomJsonTable;
import org.apache.cassandra.index.json.RandomTextTable;
import org.apache.cassandra.index.json.TextModel;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Shared setup and helpers for single-node named-partition JSON index tests.
 */
public abstract class JsonPartitionsTester extends JsonCQLTester
{
    protected static final int[] PAGE_SIZES = { 1, 2, 5, 20, 5000 };

    private static WithProperties properties;

    protected String index;
    /** Of the last {@link #page}. */
    @Nullable
    protected byte[] lastState;
    /** Of all pages. */
    protected final List<String> warnings = new ArrayList<>();

    /** The model has the counts of the moment. */
    @BeforeClass
    public static void allowNamedPartitions()
    {
        properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_STATISTICS_VALIDITY_IN_MS, 0);
    }

    @AfterClass
    public static void restoreProperties()
    {
        properties.close();
    }

    protected String indexClass()
    {
        return JsonIndex.class.getName();
    }

    protected void createTableWithIndex(String options)
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = " + options);
    }

    protected static String in(Collection<String> ids)
    {
        return ids.stream().map(id -> '\'' + id + '\'').collect(Collectors.joining(", ", " WHERE id IN (", ") AND "));
    }

    protected List<Row> page(String query, int pageSize, @Nullable byte[] state)
    {
        ResultSet result = executeNet(new SimpleStatement(formatQuery(query)).setFetchSize(pageSize).setPagingStateUnsafe(state));
        List<Row> rows = new ArrayList<>();
        for (int i = result.getAvailableWithoutFetching(); i > 0; i--)
        {
            com.datastax.driver.core.Row row = result.one();
            rows.add(new Row(row.getString(0), row.getString(1), row.getString(2)));
        }
        lastState = result.getExecutionInfo().getPagingStateUnsafe();
        warnings.addAll(result.getExecutionInfo().getWarnings());
        return rows;
    }

    protected List<Row> modelRows(String query, IntSupplier pageSize)
    {
        List<Row> rows = new ArrayList<>();
        for (UntypedResultSet.Row row : searchRows(query, pageSize))
            rows.add(new Row(row.getString("id"), row.has("doc") ? row.getString("doc") : null, row.has("note") ? row.getString("note") : null));
        return rows;
    }

    protected List<Row> pages(String query, IntSupplier pageSize)
    {
        List<Row> rows = new ArrayList<>();
        byte[] state = null;
        do
        {
            rows.addAll(page(query, pageSize.getAsInt(), state));
            state = lastState;
        }
        while (state != null);
        return rows;
    }

    /**
     * @return some keys, one of them twice and one without a row
     */
    protected static List<String> someIds(Random random, int keys)
    {
        List<String> ids = new ArrayList<>();
        for (int i = 1 + random.nextInt(12); i > 0; i--)
            ids.add("k" + random.nextInt(keys));
        ids.add(ids.get(0));
        ids.add("none");
        Collections.shuffle(ids, random);
        return ids;
    }

    protected void checkRandomPartitions()
    {
        for (int seed = 0; seed < 4; seed++)
        {
            createTableWithIndex("{}");
            Random random = new Random(seed);
            int keys = 5 + random.nextInt(40);
            RandomJsonTable writes = new RandomJsonTable(random, keys);
            JsonTableModel model = new JsonTableModel();
            for (int round = 0; round < 8; round++)
            {
                for (int i = random.nextInt(60); i > 0; i--)
                {
                    Write write = writes.write();
                    execute(write.cql, write.values);
                    model.apply(write);
                }
                int step = random.nextInt(10);
                if (step < 5)
                    flush();
                else if (step == 5)
                    compact();
                for (int i = 0; i < 15; i++)
                {
                    JsonTableModel.Query query = writes.query();
                    List<String> ids = someIds(random, keys);
                    List<Row> rows = model.rows().stream().filter(row -> ids.contains(row.id)).collect(Collectors.toList());
                    List<Row> expected = new ArrayList<>(JsonTableModel.select(rows, query.sort == null ? new JsonTableModel.Query(query.filter, null, 0) : query));
                    if (query.sort == null)
                        expected.sort(Comparator.comparing(row -> row.id));
                    if (query.limit > 0 && query.limit < expected.size())
                        expected = expected.subList(0, query.limit);
                    String cql = query.cql(index).replaceFirst(" WHERE ", in(ids));
                    JsonTableModel.assertSameRows("seed " + seed + ", round " + round + ", " + ids + ", " + query, expected,
                                                  modelRows(cql, () -> PAGE_SIZES[random.nextInt(PAGE_SIZES.length)]));
                    if (query.limit == 0)
                        assertThat(executeSearch(cql.replace("id, doc, note", "COUNT(*)")).one().getLong("count")).as(cql).isEqualTo(expected.size());
                }
            }
        }
    }

    protected void checkRandomSearches()
    {
        for (int seed = 0; seed < 4; seed++)
        {
            createTableWithIndex(RandomTextTable.INDEX_OPTIONS);
            Random random = new Random(seed);
            int keys = 5 + random.nextInt(40);
            RandomTextTable writes = new RandomTextTable(random, keys);
            JsonTableModel table = new JsonTableModel();
            for (int round = 0; round < 8; round++)
            {
                for (int i = random.nextInt(60); i > 0; i--)
                {
                    Write write = writes.write();
                    execute(write.cql, write.values);
                    table.apply(write);
                }
                if (random.nextBoolean())
                    flush();
                checkRankedQueries("seed " + seed + ", round " + round, writes, table, keys, random, false);
            }
            flush();
            compact();
            checkRankedQueries("seed " + seed + ", compacted", writes, table, keys, random, true);
        }
    }

    private void checkRankedQueries(String message, RandomTextTable writes, JsonTableModel table, int keys, Random random, boolean isCompacted)
    {
        for (int i = 0; i < 15; i++)
        {
            RandomTextTable.Query query = writes.query();
            if (query.search == null)
                continue;
            List<String> ids = someIds(random, keys);
            List<Row> rows = table.rows().stream().filter(row -> ids.contains(row.id)).collect(Collectors.toList());
            String cql = query.cql(index).replaceFirst(" WHERE ", in(ids));
            List<Row> found = modelRows(cql, () -> PAGE_SIZES[random.nextInt(PAGE_SIZES.length)]);
            String description = message + ", " + ids + ", " + query;
            if (isCompacted)
            {
                TextModel model = new TextModel(query.search, TextModel.Counts.of(query.search, rows));
                model.assertPage(description, query.filter(rows), null, query.limit, found);
                continue;
            }
            List<Row> expected = query.filter(rows).stream().filter(row -> TextModel.matches(query.search, row)).collect(Collectors.toList());
            assertThat(found).as(description).doesNotHaveDuplicates().hasSize(Math.min(query.limit, expected.size())).isSubsetOf(expected);
            assertThat(found).as(description + ", single page").isEqualTo(modelRows(cql, () -> 5000));
        }
    }
}
