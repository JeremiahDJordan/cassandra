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
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.Test;

import com.datastax.driver.core.ResultSet;

import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.index.json.JsonSAITester;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.JsonTableModel.Query;
import org.apache.cassandra.index.json.JsonTableModel.Row;
import org.apache.cassandra.index.json.JsonTableModel.Write;
import org.apache.cassandra.index.json.RandomJsonTable;
import org.apache.cassandra.index.json.query.SortOrder;
import org.apache.cassandra.utils.ByteBufferUtil;

import static com.google.common.util.concurrent.Uninterruptibles.sleepUninterruptibly;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Filters and sorts on any path of the random documents, through objects and arrays, where the shared random queries only have some.
 */
public class RandomPathsTest extends JsonSAITester
{
    private static final int SEEDS = 8;
    private static final String[] FIRST = { "address", "address", "items", "items", "tags", "price", "name", "stock" };
    /** Those of the members of the random objects, positions, and names that are neither. */
    private static final String[] NEXT = { "a", "b", "c&.d", "&&e", "0", "1", "2", "00", "first", "" };
    private static final String[] LITERALS = { "null", "null", "0", "1", "2.5", "\"ant\"", "\"bee\"", "true", "false", "{\"$date\": 1700000000000}", "[]", "{}", "[null]", "[1]", "{\"a\": 1}" };

    /** Makes a document one that the index doesn't have all values of. */
    private static final String LONG_NAME = "{\"" + "p".repeat(1100) + "\": 1, ";

    private Random random;
    private String index;
    private RandomJsonTable table;
    private JsonTableModel model;
    /** That of the last write. */
    private long timestamp;
    private final Set<String> written = new HashSet<>();

    private void createTableWithIndex(int keys)
    {
        createTableWithIndex(keys, "");
    }

    private void createTableWithIndex(int keys, String options)
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS + options);
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + '\'');
        table = new RandomJsonTable(random, keys);
        model = new JsonTableModel();
        // as the table does it
        timestamp = 1_000_000;
    }

    private void write()
    {
        Write write = table.write();
        timestamp += 1000;
        execute(write.cql, write.values);
        model.apply(write);
        written.add(write.id);
    }

    /**
     * Writes a document over a limit, as a node does that doesn't know the index yet.
     */
    private void writeOverLimit(String id, String document)
    {
        String doc = LONG_NAME + document.substring(1);
        writeUnchecked(id, doc, timestamp + 1);
        model.apply(Write.updateDoc(id, doc, timestamp + 1));
        written.add(id);
    }

    private void writeUnchecked(String id, String doc, long at)
    {
        new RowUpdateBuilder(currentTableMetadata(), at, id).add("doc", doc).build().applyUnsafe();
    }

    private void writeSome(int count, boolean hasOverLimit)
    {
        for (int i = 0; i < count; i++)
        {
            write();
            if (hasOverLimit && random.nextInt(8) == 0)
            {
                String document = table.document();
                if (document.length() > 2)
                    writeOverLimit("k" + random.nextInt(60), document);
            }
        }
    }

    @Test
    public void testRandomPaths()
    {
        for (int seed = 0; seed < SEEDS; seed++)
        {
            random = new Random(seed);
            createTableWithIndex(60);
            for (int round = 0; round < 6; round++)
            {
                writeSome(60, seed % 2 == 1);
                int step = random.nextInt(4);
                if (step < 2)
                    flush();
                else if (step == 2)
                    compact();
                for (int i = 0; i < 60; i++)
                {
                    Query query = query();
                    int pageSize = 1 + random.nextInt(20);
                    String message = "seed " + seed + ", round " + round + ", pages of " + pageSize + ", " + query;
                    List<Row> expected = model.select(query);
                    JsonTableModel.assertSameRows(message, expected, select(query, pageSize, () -> {}));

                    long after = random.nextLong();
                    long last = after + (random.nextLong() >>> 1 + random.nextInt(6));
                    if (last < after)
                        continue;
                    expected.removeIf(row -> token(row) <= after || token(row) > last);
                    String range = " AND token(id) > " + after + " AND token(id) <= " + last;
                    JsonTableModel.assertSameRows(message + range, expected, select(query.cql(index) + range, pageSize, () -> {}));
                }
            }
        }
    }

    /**
     * A search wants few of the rows of a memtable, which has only one shard.
     */
    @Test
    public void testNarrowRangesOfALargeMemtable()
    {
        for (int seed = 0; seed < 3; seed++)
        {
            random = new Random(seed);
            createTableWithIndex(3000, " WITH memtable = 'skiplist'");
            for (int round = 0; round < 3; round++)
            {
                writeSome(2000, false);
                for (int i = 0; i < 100; i++)
                {
                    Query query = query();
                    long after = random.nextLong() >> 1;
                    long last = after + (random.nextLong() >>> 3 + random.nextInt(8));
                    List<Row> expected = model.select(query);
                    expected.removeIf(row -> token(row) <= after || token(row) > last);
                    String range = " AND token(id) > " + after + " AND token(id) <= " + last;
                    JsonTableModel.assertSameRows("seed " + seed + ", round " + round + ", " + query + range, expected, select(query.cql(index) + range, 1 + random.nextInt(20), () -> {}));
                }
            }
        }
    }

    /**
     * The rows that aren't written meanwhile are all found, in their order. Of the others each has a document that it had when a page was read.
     */
    @Test
    public void testWritesBetweenPages()
    {
        for (int seed = 0; seed < SEEDS; seed++)
        {
            random = new Random(seed);
            createTableWithIndex(60);
            for (int i = 0; i < 80; i++)
            {
                writeSome(10, true);
                Query query = query();
                List<Row> before = model.select(query);
                Set<Row> right = new HashSet<>(before);
                written.clear();
                List<Row> found = select(query, 1 + random.nextInt(10), () -> {
                    writeSome(random.nextInt(4), true);
                    int step = random.nextInt(12);
                    if (step == 0)
                        flush();
                    else if (step == 1)
                        compact();
                    right.addAll(model.select(query));
                });
                String message = "seed " + seed + ", " + i + ", " + query;
                assertThat(right).as(message).containsAll(found);
                before.removeIf(row -> written.contains(row.id));
                found.removeIf(row -> written.contains(row.id));
                JsonTableModel.assertSameRows(message, before, found);
            }
        }
    }

    /**
     * Documents are written again and again, over a limit or not, always with the same values otherwise, so that each query has the same rows all the time.
     */
    @Test
    public void testSameValuesAreWrittenDuringSearches() throws Exception
    {
        random = new Random(1);
        createTableWithIndex(100);
        writeSome(300, false);
        flush();
        List<Row> rows = model.select(new Query("{\"price\": {\"$exists\": true}}", null, 0));
        rows.removeIf(row -> row.doc.length() < 3);
        List<Query> queries = new ArrayList<>();
        for (int i = 0; i < 100; i++)
            queries.add(i % 2 == 0 ? new Query(null, new SortOrder(i % 4 == 0 ? "price" : path(), random.nextBoolean()), 0) : query());
        for (Query query : queries)
            JsonTableModel.assertSameRows(query.toString(), model.select(query), select(query, 100, () -> {}));
        AtomicBoolean isOver = new AtomicBoolean();
        ExecutorService threads = Executors.newFixedThreadPool(4);
        try
        {
            List<Future<?>> searches = new ArrayList<>();
            for (int thread = 0; thread < 3; thread++)
            {
                int first = thread;
                searches.add(threads.submit(() -> {
                    for (int i = first; !isOver.get(); i++)
                    {
                        Query query = queries.get(i % queries.size());
                        assertThat(ids(select(query, 7 + 20 * first, () -> {}))).as(query.toString()).isEqualTo(ids(model.select(query)));
                    }
                }));
            }
            searches.add(threads.submit(() -> {
                Random ofThread = new Random(2);
                for (long at = timestamp + 1; !isOver.get(); at++)
                {
                    // the index has a limit for these documents
                    sleepUninterruptibly(1, TimeUnit.MILLISECONDS);
                    Row row = rows.get(ofThread.nextInt(rows.size()));
                    writeUnchecked(row.id, ofThread.nextBoolean() ? row.doc : LONG_NAME + row.doc.substring(1), at);
                }
            }));
            for (int i = 0; i < 40; i++)
            {
                sleepUninterruptibly(200, TimeUnit.MILLISECONDS);
                if (i % 5 == 4)
                    compact();
                else
                    flush();
            }
            isOver.set(true);
            for (Future<?> search : searches)
                search.get();
        }
        finally
        {
            isOver.set(true);
            threads.shutdownNow();
        }
    }

    private static List<String> ids(List<Row> rows)
    {
        List<String> ids = new ArrayList<>();
        for (Row row : rows)
            ids.add(row.id);
        return ids;
    }

    private long token(Row row)
    {
        return currentTableMetadata().partitioner.getToken(ByteBufferUtil.bytes(row.id)).getLongValue();
    }

    private List<Row> select(Query query, int pageSize, Runnable betweenPages)
    {
        return select(query.cql(index), pageSize, betweenPages);
    }

    private List<Row> select(String cql, int pageSize, Runnable betweenPages)
    {
        List<Row> rows = new ArrayList<>();
        ResultSet result = executeNetWithPaging(cql, pageSize);
        while (true)
        {
            if (result.getAvailableWithoutFetching() == 0 && !result.isFullyFetched())
                betweenPages.run();
            com.datastax.driver.core.Row row = result.one();
            if (row == null)
                return rows;
            rows.add(new Row(row.getString(0), row.getString(1), row.getString(2)));
        }
    }

    private String path()
    {
        StringBuilder path = new StringBuilder(FIRST[random.nextInt(FIRST.length)]);
        for (int i = random.nextInt(3); i > 0; i--)
            path.append('.').append(NEXT[random.nextInt(NEXT.length)]);
        return path.toString();
    }

    private String literal()
    {
        return LITERALS[random.nextInt(LITERALS.length)];
    }

    private String condition()
    {
        String operand;
        switch (random.nextInt(12))
        {
            case 0:
                operand = "{\"$ne\": " + literal() + '}';
                break;
            case 1:
            case 2:
                operand = "{\"$in\": [" + literal() + ", " + literal() + "]}";
                break;
            case 3:
                operand = "{\"$nin\": [" + literal() + ", " + literal() + "]}";
                break;
            case 4:
                operand = "{\"$all\": [" + literal() + (random.nextBoolean() ? "" : ", " + literal()) + "]}";
                break;
            case 5:
                operand = "{\"$exists\": " + random.nextBoolean() + '}';
                break;
            case 6:
                operand = "{\"$size\": " + random.nextInt(4) + '}';
                break;
            case 7:
                operand = "{\"$gt\": 0}";
                break;
            case 8:
                operand = "{\"$lte\": \"bee\"}";
                break;
            default:
                operand = literal();
        }
        return '{' + "\"" + path() + "\": " + operand + '}';
    }

    private Query query()
    {
        String filter;
        switch (random.nextInt(6))
        {
            case 0:
                filter = null;
                break;
            case 1:
                filter = "{\"$or\": [" + condition() + ", " + condition() + "]}";
                break;
            case 2:
                filter = "{\"$and\": [" + condition() + ", " + condition() + "]}";
                break;
            case 3:
                filter = "{\"$not\": " + condition() + '}';
                break;
            default:
                filter = condition();
        }
        SortOrder sort = filter != null && random.nextInt(3) == 0 ? null : new SortOrder(path(), random.nextBoolean());
        return new Query(filter, sort, 0);
    }
}
