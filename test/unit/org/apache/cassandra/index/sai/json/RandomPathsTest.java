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
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.index.json.FilteredKeys;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.JsonSAITester;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.JsonTableModel.Query;
import org.apache.cassandra.index.json.JsonTableModel.Row;
import org.apache.cassandra.index.json.JsonTableModel.Write;
import org.apache.cassandra.index.json.RandomJsonTable;
import org.apache.cassandra.index.json.query.SortOrder;
import org.apache.cassandra.index.json.search.NarrowSearches;
import org.apache.cassandra.index.sai.disk.json.PatternWalks;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static com.google.common.util.concurrent.Uninterruptibles.sleepUninterruptibly;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Filters and sorts on any path of the random documents, through objects and arrays, where the shared random queries only have some.
 */
public class RandomPathsTest extends JsonSAITester
{
    private static final int SEEDS = 8;
    private static final String[] FIRST = { "address", "address", "items", "items", "tags", "price", "name", "stock" };
    /** Those of the members of the random objects, positions, digits that are one or the other, and names that are neither. */
    private static final String[] NEXT = { "a", "b", "c&.d", "&&e", "0", "1", "2", "&0", "&1", "&2", "&=0", "&=1", "00", "first", "" };
    private static final String[] LITERALS = { "null", "null", "0", "1", "2.5", "\"ant\"", "\"bee\"", "true", "false", "{\"$date\": 1700000000000}", "[]", "{}", "[null]", "[1]", "{\"a\": 1}", "[{}]", "[[]]", "{\"b\": null}" };

    /** Makes a document one that the index doesn't have all values of. */
    private static final String LONG_NAME = "{\"" + "p".repeat(1100) + "\": 1, ";

    private Random random;
    private String index;
    private RandomJsonTable table;
    private JsonTableModel model;
    /** That of the last write. */
    private long timestamp;
    private final Set<String> written = new HashSet<>();
    private int maxRowsCounted;

    private void createTableWithIndex(int keys)
    {
        createTableWithIndex(keys, "", "{}");
    }

    private void createTableWithIndex(int keys, String options, String indexOptions)
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS + options);
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = " + indexOptions);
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

    @Before
    public void countFewRows()
    {
        maxRowsCounted = JsonFilteredKeys.maxRowsCounted;
        JsonFilteredKeys.maxRowsCounted = 3;
    }

    @After
    public void reset()
    {
        PatternWalks.reset();
        NarrowSearches.reset();
        JsonFilteredKeys.maxRowsCounted = maxRowsCounted;
    }

    @Test
    public void testRandomPaths()
    {
        for (int seed = 0; seed < SEEDS; seed++)
        {
            random = new Random(seed);
            createTableWithIndex(60, "", seed % 4 < 2 ? "{}" : "{'text_paths': 'status', 'pattern_paths': 'items, items.a, items.b, lines.a, tags, price, name.first, address.a'}");
            PatternWalks.keepRows(seed % 2 == 0 ? 1 : 1024);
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
                    assertThat(executeSearch(query.cql(index).replace("id, doc, note", "count(*)")).one().getLong("count")).as(message).isEqualTo(expected.size());
                    if (query.filter != null)
                    {
                        assertFilterOfVectors(message, query.filter, expected);
                        if (seed % 4 >= 2)
                            assertRanked(message, query.filter, expected);
                    }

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
     * A search by score asks for the keys that the filter keeps first, and reads their rows or looks for their words.
     */
    private void assertRanked(String message, String filter, List<Row> expected)
    {
        if (random.nextBoolean())
            NarrowSearches.readRows();
        else
            NarrowSearches.reset();
        Set<String> found = new HashSet<>();
        for (UntypedResultSet.Row row : executeSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 1000", "{\"filter\": " + filter + ", \"sort\": {\"$search\": {\"query\": \"new\", \"path\": \"status\"}}}"))
            found.add(row.getString("id"));
        Set<String> wanted = new HashSet<>();
        for (Row row : expected)
        {
            if (row.doc.contains("\"status\": \"new\""))
                wanted.add(row.id);
        }
        assertThat(found).as(message + ", ranked").isEqualTo(wanted);
    }

    /**
     * The search for the nearest vectors asks for the keys that the filter may keep, and about some whether it does. With more rows than are counted it asks for a better estimate.
     */
    private void assertFilterOfVectors(String message, String filter, List<Row> expected)
    {
        JsonIndex json = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index);
        JsonExpression expression = json.customExpressionFor(currentTableMetadata(), ByteBufferUtil.bytes("{\"filter\": " + filter + '}'));
        List<RowKey> all = new ArrayList<>();
        for (Row row : model.select(new Query(null, null, 0)))
            all.add(RowKey.of(currentTableMetadata().partitioner.decorateKey(ByteBufferUtil.bytes(row.id))));
        Collections.sort(all);
        Set<ByteBuffer> listed = new HashSet<>();
        Set<ByteBuffer> retained = new HashSet<>();
        try (FilteredKeys keys = json.filteredKeys(expression, List.of(DataRange.allData(currentTableMetadata().partitioner).keyRange()), FBUtilities.nowInSeconds(), steps -> {}))
        {
            keys.expected();
            for (RowKey key : keys.retain(all))
                retained.add(key.partitionKey.getKey());
            for (RowKey key = keys.next(); key != null; key = keys.next())
                listed.add(key.partitionKey.getKey());
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
        for (Row row : expected)
        {
            assertThat(listed).as(message).contains(ByteBufferUtil.bytes(row.id));
            assertThat(retained).as(message).contains(ByteBufferUtil.bytes(row.id));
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
            createTableWithIndex(3000, " WITH memtable = 'skiplist'", "{}");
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
            queries.add(i % 2 == 0 ? new Query(null, new SortOrder(i % 4 == 0 ? "price" : sortPath(), random.nextBoolean()), 0) : query());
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
        for (UntypedResultSet.Row row : searchRows(cql, () -> {
            if (!rows.isEmpty())
                betweenPages.run();
            return pageSize;
        }))
            rows.add(new Row(row.getString("id"), row.has("doc") ? row.getString("doc") : null, row.has("note") ? row.getString("note") : null));
        return rows;
    }

    private String path()
    {
        // each of the digits can be a position or a member, so there are more ways than are looked up
        if (random.nextInt(20) == 0)
        {
            StringBuilder digits = new StringBuilder("items");
            for (int i = 2 + random.nextInt(4); i > 0; i--)
                digits.append('.').append(random.nextInt(2));
            return digits.toString();
        }
        StringBuilder path = new StringBuilder(FIRST[random.nextInt(FIRST.length)]);
        for (int i = random.nextInt(3); i > 0; i--)
            path.append('.').append(NEXT[random.nextInt(NEXT.length)]);
        return path.toString();
    }

    /**
     * An order is only possible by the first element of an array.
     */
    private String sortPath()
    {
        return path().replaceAll("\\.&?[1-9]\\b", ".&0");
    }

    private String literal()
    {
        return LITERALS[random.nextInt(LITERALS.length)];
    }

    private String condition()
    {
        if (random.nextInt(6) == 0)
            return table.elementCondition();
        // the same strings are in arrays in the array
        if (random.nextInt(8) == 0)
        {
            String[] ofString = { "{\"$like\": \"ant\"}", "{\"$regexp\": \"ant\"}", "{\"$like\": \"b%\"}", "{\"$fuzzy\": \"bea\"}" };
            String ofElement = "{\"" + (random.nextBoolean() ? "items" : "address.a") + "\": {\"$elemMatch\": {\"\": " + ofString[random.nextInt(ofString.length)] + "}}}";
            return random.nextBoolean() ? ofElement : "{\"$not\": " + ofElement + '}';
        }
        // an index with pattern_paths looks up patterns with three letters in a row
        if (random.nextInt(8) == 0)
            return "{\"lines." + (random.nextBoolean() ? "1" : "&1") + ".a\": {\"$like\": \"" + (random.nextBoolean() ? "%ant%" : "%bee%") + "\"}}";
        String path = random.nextInt(6) == 0 ? "lines." + NEXT[random.nextInt(8) + 4] + (random.nextBoolean() ? ".a" : ".b") : path();
        String operand;
        switch (random.nextInt(17))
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
                operand = "{\"$size\": " + (random.nextBoolean() ? random.nextInt(4) + "}" : "{\"$gte\": " + random.nextInt(3) + ", \"$lt\": 3}}");
                break;
            case 7:
                operand = "{\"$gt\": 0}";
                break;
            case 8:
                operand = "{\"$lte\": \"bee\"}";
                break;
            case 9:
                operand = "{\"$hasValue\": " + random.nextBoolean() + '}';
                break;
            case 10:
                operand = "{\"$exists\": true, \"$null\": false}";
                break;
            case 11:
                String[] ofElement = { "\"$eq\": " + literal(), "\"$in\": [" + literal() + ", " + literal() + ']', "\"$gte\": 0, \"$lt\": 5", "\"$gt\": \"b\"" };
                operand = "{\"$elemMatch\": {" + ofElement[random.nextInt(ofElement.length)] + "}}";
                break;
            case 12:
                String[] patterns = { "b%", "%e%", "%bee%", "%ant%", "ant%", "bee", "ant" };
                operand = random.nextInt(4) == 0 ? "{\"$fuzzy\": \"bea\"}" : "{\"$like\": \"" + patterns[random.nextInt(patterns.length)] + "\"}";
                break;
            default:
                operand = literal();
        }
        return '{' + "\"" + path + "\": " + operand + '}';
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
        // the shared ones have some that these haven't, such as areas
        if (random.nextInt(8) == 0)
            filter = table.filter();
        SortOrder sort = filter != null && random.nextInt(3) == 0 ? null : new SortOrder(sortPath(), random.nextBoolean());
        return new Query(filter, sort, 0);
    }
}
