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
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.FilteredPartition;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.ExcludingBounds;
import org.apache.cassandra.dht.IncludingExcludingBounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.FilteredKeys;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.RandomJsonTable;
import org.apache.cassandra.index.json.RandomTenantTable;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.OpOrder;
import org.awaitility.Awaitility;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests of named-partition JSON index methods that configure mapping and access modes themselves.
 */
public class JsonClusteringsDirectTest extends JsonClusteringsTester
{

    /**
     * The words are counted in all rows of the tenant, on disk and in memory, whatever the filter leaves. Only those in memory are looked up.
     */
    @Test
    public void testLimitOfATenantWithManyRows()
    {
        createTable("CREATE TABLE %s " + RandomTenantTable.COLUMNS);
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (body) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
        for (int i = 0; i < 5000; i++)
        {
            execute("INSERT INTO %s (tenant, bucket, doc, chunk, body, note) VALUES ('t', 0, ?, 1, ?, ?)", "d" + i, "{\"title\": \"shoe w" + i % 100 + "\", \"n\": " + i + '}', "note " + i);
            if (i == 4500)
                flush();
        }
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 500_000))
        {
            String expression = "{\"filter\": {\"n\": {\"$in\": [7, 107, 4907]}}, \"sort\": {\"$search\": {\"query\": \"w7\", \"path\": \"title\"}}}";
            assertThat(notes(select("tenant = 't' AND bucket = 0", expression).replace("note", RandomTenantTable.SELECTED) + " LIMIT 10", 10)).containsExactlyInAnyOrder("note 7", "note 107", "note 4907");
        }
    }

    /**
     * The memory of a memtable that is flushed isn't given back as long as its words and rows are counted.
     */
    @Test
    public void testMemtablesStayUntilTheirWordsAreCounted() throws Exception
    {
        createTable("CREATE TABLE %s " + RandomTenantTable.COLUMNS);
        index = createIndex("CREATE CUSTOM INDEX ON %s (body) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
        execute("INSERT INTO %s (tenant, bucket, doc, chunk, body) VALUES ('t', 0, 'd', 1, '{\"title\": \"shoe\"}')");
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        JsonIndex jsonIndex = (JsonIndex) table.indexManager.getIndexByName(index);
        TextQuery query = jsonIndex.textPaths().query("shoe", Map.of("title", 1f), new TextQuery.Options(false, 0, 0, false, null));
        DecoratedKey key = table.decorateKey(CompositeType.getInstance(UTF8Type.instance, Int32Type.instance).decompose("t", 0));
        for (List<AbstractBounds<PartitionPosition>> partitions : Arrays.asList(null, List.<AbstractBounds<PartitionPosition>>of(new Bounds<>(key, key))))
        {
            AtomicInteger looks = new AtomicInteger();
            jsonIndex.statistics(query, partitions, null, steps -> {
                OpOrder.Barrier barrier = table.readOrdering.newBarrier();
                barrier.issue();
                assertThat(barrier.allPriorOpsAreFinished()).isFalse();
                looks.incrementAndGet();
            });
            assertThat(looks.get()).isPositive();
        }
    }

    /**
     * The filter gives the same rows for several partitions together as for each by itself, in the order of the partitions.
     */
    @Test
    public void testFilterOfSeveralPartitions() throws Exception
    {
        int found = 0;
        for (int seed = 0; seed < 30; seed++)
        {
            Random random = new Random(seed);
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, seed % 2 == 0))
            {
                boolean hasClusterings = seed % 3 > 0;
                createTable("CREATE TABLE %s " + (hasClusterings ? RandomTenantTable.COLUMNS : "(id text PRIMARY KEY, doc text, note text)"));
                disableCompaction();
                index = createIndex("CREATE CUSTOM INDEX ON %s (" + (hasClusterings ? "body" : "doc") + ") USING '" + JsonIndex.class.getName() + '\'');
                RandomTenantTable rows = new RandomTenantTable(random);
                RandomJsonTable documents = new RandomJsonTable(random, 40);
                for (int flushes = random.nextInt(6); flushes >= 0; flushes--)
                {
                    for (int i = 10 + random.nextInt(150); i > 0; i--)
                    {
                        JsonTableModel.Write write = documents.write();
                        if (hasClusterings)
                            execute(rows.write());
                        else
                            execute(write.cql, write.values);
                    }
                    if (flushes > 0 || random.nextBoolean())
                        flush();
                }
                ColumnFamilyStore table = getCurrentColumnFamilyStore();
                List<FilteredPartition> stored = Util.getAll(Util.cmd(table).build());
                for (int i = 0; i < 40; i++)
                {
                    String filter = documents.query().filter;
                    if (filter == null || filter.contains("\"_id\""))
                        continue;
                    List<AbstractBounds<PartitionPosition>> partitions = random.ints(2 + random.nextInt(20), 0, hasClusterings ? 9 : 42).distinct()
                                                                               .mapToObj(partition -> table.decorateKey(hasClusterings ? tenant(partition) : UTF8Type.instance.decompose("k" + partition)))
                                                                               .sorted().map(key -> new Bounds<PartitionPosition>(key, key)).collect(Collectors.toList());
                    List<RowKey> matching = matchingKeys(filter, partitions, stored);
                    List<RowKey> alone = new ArrayList<>();
                    for (AbstractBounds<PartitionPosition> partition : partitions)
                        alone.addAll(filteredKeys(filter, List.of(partition), steps -> {}));
                    // both can have keys of rows that don't match
                    for (List<RowKey> keys : List.of(filteredKeys(filter, partitions, steps -> {}), alone))
                        assertThat(keys).as("seed %d, %s in %s", seed, filter, partitions).allMatch(key -> RowKey.rangeOf(partitions, key.partitionKey) >= 0)
                                        .filteredOn(matching::contains).isEqualTo(matching);
                    found += matching.size();
                }
            }
        }
        assertThat(found).isPositive();
    }

    private static ByteBuffer tenant(int partition)
    {
        return CompositeType.getInstance(UTF8Type.instance, Int32Type.instance).decompose("t" + partition / 3, partition % 3);
    }

    private JsonIndex jsonIndex()
    {
        return (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index);
    }

    private JsonExpression expression(String filter)
    {
        return (JsonExpression) jsonIndex().customExpressionFor(getCurrentColumnFamilyStore().metadata(), ByteBufferUtil.bytes("{\"filter\": " + filter + '}'));
    }

    /**
     * @param stored all rows of the table, read without the index
     */
    private List<RowKey> matchingKeys(String filter, List<AbstractBounds<PartitionPosition>> partitions, List<FilteredPartition> stored)
    {
        TableMetadata table = getCurrentColumnFamilyStore().metadata();
        JsonExpression expression = expression(filter);
        List<RowKey> matching = new ArrayList<>();
        for (FilteredPartition partition : stored)
        {
            if (RowKey.rangeOf(partitions, partition.partitionKey()) < 0)
                continue;
            for (Row row : partition.rows())
            {
                if (expression.isSatisfiedBy(table, partition.partitionKey(), row, FBUtilities.nowInSeconds()))
                    matching.add(RowKey.of(partition.partitionKey(), row.clustering(), table.comparator));
            }
        }
        return matching;
    }

    private List<RowKey> filteredKeys(String filter, List<AbstractBounds<PartitionPosition>> partitions, SearchLimit work) throws IOException
    {
        List<RowKey> found = new ArrayList<>();
        try (FilteredKeys keys = jsonIndex().filteredKeys(expression(filter), partitions, FBUtilities.nowInSeconds(), work))
        {
            for (RowKey key = keys.next(); key != null; key = keys.next())
                found.add(key);
        }
        return found;
    }

    /**
     * The values of a filter are looked up once for all partitions, and only the rows of each partition are looked for.
     */
    @Test
    public void testStepsOfAFilterInSeveralPartitions() throws Exception
    {
        createTable("CREATE TABLE %s (k int, c int, body text, PRIMARY KEY (k, c))");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (body) USING '" + JsonIndex.class.getName() + '\'');
        for (int i = 0; i < 1000; i++)
        {
            execute("INSERT INTO %s (k, c, body) VALUES (?, ?, ?)", i % 100, i, "{\"n\": " + i + '}');
            if (i == 500)
                flush();
        }
        flush();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        List<AbstractBounds<PartitionPosition>> partitions = IntStream.range(0, 50).mapToObj(key -> table.decorateKey(Int32Type.instance.decompose(key))).sorted()
                                                                      .map(key -> new Bounds<PartitionPosition>(key, key)).collect(Collectors.toList());
        AtomicLong together = new AtomicLong();
        AtomicLong alone = new AtomicLong();
        // one of them has a row
        filteredKeys("{\"n\": 7}", partitions, together::addAndGet);
        for (AbstractBounds<PartitionPosition> partition : partitions)
            filteredKeys("{\"n\": 7}", List.of(partition), alone::addAndGet);
        assertThat(together.get()).isLessThan(alone.get() / 2);
    }

    /**
     * Partitions with one token are told apart at both ends of a range.
     */
    @Test
    public void testEdgesOfRangesWithEqualTokens() throws Exception
    {
        createTable("CREATE TABLE %s (k blob, c int, body text, PRIMARY KEY (k, c))");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (body) USING '" + JsonIndex.class.getName() + '\'');
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        List<DecoratedKey> keys = new ArrayList<>();
        ByteBuffer prefix = ByteBufferUtil.bytes("same_token_for_all");
        for (int i = 0; i < 4; i++)
            keys.add(table.decorateKey(Util.generateMurmurCollision(prefix, (byte) i)));
        for (int i = 0; i < 20; i++)
            keys.add(table.decorateKey(ByteBufferUtil.bytes("other" + i)));
        Collections.sort(keys);
        List<DecoratedKey> rows = new ArrayList<>();
        for (int i = 0; i < keys.size(); i++)
        {
            for (int c = 0; c <= i % 5; c++)
            {
                execute("INSERT INTO %s (k, c, body) VALUES (?, ?, '{\"n\": 1}')", keys.get(i).getKey(), c);
                rows.add(keys.get(i));
            }
        }
        flush();

        List<PartitionPosition> edges = new ArrayList<>(keys);
        for (DecoratedKey key : keys)
        {
            edges.add(key.getToken().minKeyBound());
            edges.add(key.getToken().maxKeyBound());
        }
        edges.add(table.getPartitioner().getMinimumToken().minKeyBound());
        JsonIndexGroup group = (JsonIndexGroup) table.indexManager.listIndexGroups().iterator().next();
        for (PartitionPosition left : edges)
        {
            for (PartitionPosition right : edges)
            {
                if (!right.isMinimum() && left.compareTo(right) >= 0)
                    continue;
                List<AbstractBounds<PartitionPosition>> ranges = new ArrayList<>(List.of(new Range<>(left, right), new ExcludingBounds<>(left, right)));
                if (!right.isMinimum())
                    ranges.addAll(List.of(new Bounds<>(left, right), new IncludingExcludingBounds<>(left, right)));
                for (AbstractBounds<PartitionPosition> range : ranges)
                {
                    int[] expected = IntStream.range(0, rows.size()).filter(row -> range.contains(rows.get(row))).toArray();
                    try (JsonIndexView view = group.view(List.of(range), false, steps -> {}))
                    {
                        int[] runs = view.segments().isEmpty() ? new int[0] : view.segments().get(0).rowsIn(table, steps -> {});
                        assertThat(runs).as("%s", range).isEqualTo(expected.length == 0 ? new int[0] : new int[]{ expected[0], expected[expected.length - 1] + 1 });
                    }
                }
            }
        }
    }

    /**
     * Through the chunk cache the entries of all pages of keys are loaded, and the pages that tell where a partition starts and ends, before a search reads them.
     */
    @Test
    public void testEdgesOfLargePartitionsAreAskedFor() throws Exception
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, false))
        {
            createTable("CREATE TABLE %s (k int, c text, body text, PRIMARY KEY (k, c))");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s (body) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
            // four rows in a page of keys, and nine of ten in one partition
            String clustering = "c".repeat(900);
            for (int i = 0; i < 20_000; i++)
                execute("INSERT INTO %s (k, c, body) VALUES (?, ?, '{\"title\": \"shoe\"}')", i % 10 == 0 ? i / 10 % 7 : 7, clustering + i);
            flush();
            ColumnFamilyStore table = getCurrentColumnFamilyStore();
            JsonIndexGroup group = (JsonIndexGroup) table.indexManager.listIndexGroups().iterator().next();
            DecoratedKey key = table.decorateKey(Int32Type.instance.decompose(7));
            ChunkCache.instance.clear();
            try (JsonIndexView view = group.view(List.of(new Bounds<>(key, key)), false, steps -> {}))
            {
                view.askForEdges(steps -> {});
                int chunksOfEntries = (int) (view.segments().get(0).segment.keys.bytesOfDirectory() / PageAware.PAGE_SIZE);
                // a look-up of the partition reads only some of them
                assertThat(chunksOfEntries).isGreaterThan(12);
                Awaitility.await().untilAsserted(() -> assertThat(chunksInCache(table, "JsonMeta.db")).isGreaterThanOrEqualTo(chunksOfEntries));
                int chunksOfKeys = chunksInCache(table, "RowKeys.db");
                assertThat(chunksOfKeys).isPositive();
                int[] runs = view.segments().get(0).rowsIn(table, steps -> {});
                assertThat(runs[1] - runs[0]).isEqualTo(18_000);
                // the look-ups for the edges need no other pages
                assertThat(chunksInCache(table, "RowKeys.db")).isEqualTo(chunksOfKeys);
            }
        }
    }

    /**
     * The few rows of the partition are compared with the pattern, and not all words of the memtable.
     */
    @Test
    public void testPatternOfAWordInAPartitionInMemory()
    {
        createTable("CREATE TABLE %s (k int, c int, body text, PRIMARY KEY (k, c))");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (body) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
        for (int i = 0; i < 2000; i++)
            execute("INSERT INTO %s (k, c, body) VALUES (?, ?, ?)", i % 100, i, "{\"title\": \"" + (i % 200 == 7 ? "database" : "table") + i + "\", \"n\": " + i + ", \"sizes\": [" + i % 200 + "]}");
        for (String condition : new String[]{ "\"title\": {\"$match\": {\"like\": \"%%base%%\"}}", "\"sizes\": {\"$elemMatch\": {\"$gte\": 5, \"$lt\": 9}}" })
        {
            String query = "SELECT c FROM %s WHERE k = 7 AND expr(" + index + ", '{\"filter\": {" + condition + '}';
            assertRows(executeSearch(query + ", \"sort\": {\"n\": -1}}') LIMIT 3"), row(1807), row(1607), row(1407));
            assertThat(executeSearch(query + "}')")).hasSize(10);
        }
    }

    /**
     * @return how many chunks the cache has of the files with this end of their names
     */
    private static int chunksInCache(ColumnFamilyStore table, String name)
    {
        int chunks = 0;
        // the cache knows the files by their whole paths
        for (File file : table.getDirectories().getCFDirectories().get(0).tryList())
            chunks += file.name().endsWith(name) ? ChunkCache.instance.sizeOfFile(file.toCanonical()) : 0;
        return chunks;
    }

    /**
     * Through the chunk cache the lists of all words are loaded before the first one is counted.
     */
    @Test
    public void testListsOfCountedWordsAreAskedFor() throws Exception
    {
        Config.DiskAccessMode accessMode = DatabaseDescriptor.getIndexAccessMode();
        DatabaseDescriptor.setIndexAccessMode(Config.DiskAccessMode.standard);
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, false))
        {
            createTable("CREATE TABLE %s (k int, c int, body text, PRIMARY KEY (k, c))");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s (body) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
            for (int i = 0; i < 1000; i++)
                execute("INSERT INTO %s (k, c, body) VALUES (?, ?, ?)", i % 3, i, "{\"title\": \"shoe w" + i % 10 + "\"}");
            flush();
            ColumnFamilyStore table = getCurrentColumnFamilyStore();
            JsonIndex jsonIndex = (JsonIndex) table.indexManager.getIndexByName(index);
            DecoratedKey key = table.decorateKey(Int32Type.instance.decompose(1));
            TextQuery query = jsonIndex.textPaths().query("shoe w7", Map.of("title", 1f), new TextQuery.Options(false, 0, 0, false, null));
            // opens the words
            jsonIndex.statistics(query, List.of(new Bounds<>(key, key)), null, steps -> {});
            ChunkCache.instance.clear();
            AtomicInteger counted = new AtomicInteger();
            // the first look-up ends at what is missing, and is made again when all lists were asked for
            jsonIndex.statistics(query, List.of(new Bounds<>(key, key)), null, steps -> {
                if (steps == SearchSteps.LOOKUP && counted.incrementAndGet() == 2)
                    Awaitility.await().untilAsserted(() -> assertThat(chunksInCache(table, "TextRows.db")).isPositive());
            });
            assertThat(counted.get()).isEqualTo(3);
        }
        finally
        {
            DatabaseDescriptor.setIndexAccessMode(accessMode);
        }
    }
}
